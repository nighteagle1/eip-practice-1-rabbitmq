"""Сервис заявок: проверка наличия запчастей и просмотр заявки."""
import re
from contextlib import asynccontextmanager
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Query

from . import orders
from .config import Settings
from .warehouse_client import BadRequest, UnknownSku, WarehouseClient

SKU_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

MESSAGES = {
    "timeout": "Склад не ответил вовремя. Наличие не выяснено, повторите позже.",
    "warehouse_unavailable": "Склад временно недоступен. Наличие не выяснено, повторите позже.",
    "bad_response": "Склад вернул некорректный ответ. Наличие не выяснено.",
    "circuit_open": "Обращения к складу временно приостановлены. Повторите позже.",
    "overloaded": "Слишком много одновременных проверок склада. Повторите позже.",
}


def create_app(settings: Optional[Settings] = None,
               transport: Optional[httpx.AsyncBaseTransport] = None,
               client: Optional[WarehouseClient] = None) -> FastAPI:
    settings = settings or Settings.from_env()
    http = httpx.AsyncClient(base_url=settings.base_url, transport=transport)
    warehouse = client or WarehouseClient(settings, http)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        yield
        await http.aclose()

    app = FastAPI(title="Сервис заявок", lifespan=lifespan)
    app.state.warehouse = warehouse

    @app.get("/v1/parts/{sku}/availability")
    async def availability(sku: str, quantity: int = Query(...)):
        if not SKU_RE.match(sku) or quantity < 1:
            raise HTTPException(400, "Некорректный артикул или количество")
        try:
            r = await warehouse.check(sku, quantity)
        except UnknownSku:
            raise HTTPException(404, f"Неизвестный артикул {sku}")
        except BadRequest:
            raise HTTPException(400, "Склад отклонил запрос как некорректный")
        if r.available is None:
            return {"sku": sku, "quantity": quantity, "status": "unknown",
                    "available": None, "reason": r.reason,
                    "message": MESSAGES[r.reason], "retry_after_seconds": 30
                    if r.reason == "circuit_open" else 5}
        return {"sku": sku, "quantity": quantity,
                "status": "available" if r.available else "insufficient",
                "available": r.available}

    @app.get("/v1/orders/{order_id}")
    async def get_order(order_id: str):
        # Склад не вызывается: просмотр не зависит от его скорости.
        order = orders.get_order(order_id)
        if order is None:
            raise HTTPException(404, f"Заявка {order_id} не найдена")
        return order

    @app.get("/health/live")
    async def live():
        return {"status": "ok"}

    @app.get("/health/ready")
    async def ready():
        return {"status": "ok", "warehouse_breaker": warehouse.breaker.state,
                "warehouse_slots_in_use": warehouse.bulkhead.in_use}

    return app


app = create_app()
