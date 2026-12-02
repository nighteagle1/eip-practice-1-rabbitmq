"""Клиент склада: Bulkhead -> Circuit Breaker -> Timeout -> Retry."""
import asyncio
import random
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional

import httpx

from .bulkhead import Bulkhead, BulkheadFull
from .circuit_breaker import CircuitBreaker
from .config import Settings

# Причины, по которым наличие выяснить не удалось.
TIMEOUT = "timeout"
UNAVAILABLE = "warehouse_unavailable"   # 503, сетевая ошибка, 5xx
BAD_RESPONSE = "bad_response"
CIRCUIT_OPEN = "circuit_open"
OVERLOADED = "overloaded"


class UnknownSku(Exception):
    """Склад вернул 404."""


class BadRequest(Exception):
    """Склад вернул 400."""


@dataclass
class Availability:
    sku: str
    quantity: int
    # True/False - ответ склада, None - наличие неизвестно.
    available: Optional[bool]
    reason: Optional[str] = None


class WarehouseClient:
    def __init__(self, settings: Settings, http: httpx.AsyncClient,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 clock: Callable[[], float] = time.monotonic,
                 breaker: Optional[CircuitBreaker] = None):
        self.s = settings
        self.http = http
        self._sleep = sleep
        self._clock = clock
        self.breaker = breaker or CircuitBreaker(
            settings.breaker_threshold, settings.breaker_reset)
        self.bulkhead = Bulkhead(settings.bulkhead_slots, settings.bulkhead_wait)

    async def check(self, sku: str, quantity: int) -> Availability:
        # Circuit Breaker проверяется первым: при Open отказ мгновенный
        # и слот Bulkhead не расходуется.
        if self.breaker.state == "open":
            return Availability(sku=sku, quantity=quantity, available=None, reason=CIRCUIT_OPEN)
        try:
            async with self.bulkhead.slot():
                return await self._with_retries(sku, quantity)
        except BulkheadFull:
            return Availability(sku=sku, quantity=quantity, available=None, reason=OVERLOADED)

    async def _with_retries(self, sku: str, quantity: int) -> Availability:
        deadline = self._clock() + self.s.total_budget
        reason = UNAVAILABLE
        for attempt in range(self.s.max_attempts):
            if not self.breaker.allow():
                return Availability(sku=sku, quantity=quantity, available=None, reason=CIRCUIT_OPEN)
            remaining = deadline - self._clock()
            if remaining <= 0:
                self.breaker.release_probe()
                break
            try:
                return await self._attempt(sku, quantity,
                                           min(self.s.attempt_timeout, remaining))
            except _Transient as e:
                reason = e.reason
            # Пауза растёт вдвое, jitter разводит повторы разных клиентов.
            pause = self.s.retry_base_delay * 2 ** attempt * random.uniform(0.5, 1.0)
            if attempt + 1 >= self.s.max_attempts or deadline - self._clock() <= pause:
                break
            await self._sleep(pause)
        return Availability(sku=sku, quantity=quantity, available=None, reason=reason)

    async def _attempt(self, sku: str, quantity: int, timeout: float) -> Availability:
        try:
            # asyncio.timeout - жёсткий предел независимо от транспорта.
            async with asyncio.timeout(timeout):
                resp = await self.http.get(
                    f"/v1/parts/{sku}/availability",
                    params={"quantity": quantity}, timeout=timeout)
        except (TimeoutError, httpx.TimeoutException):
            self.breaker.record_failure()
            raise _Transient(TIMEOUT)
        except httpx.TransportError:
            self.breaker.record_failure()
            raise _Transient(UNAVAILABLE)
        except asyncio.CancelledError:
            self.breaker.release_probe()
            raise

        code = resp.status_code
        if code == 200:
            try:
                available = resp.json()["available"]
                if not isinstance(available, bool):
                    raise ValueError
            except (ValueError, KeyError, TypeError):
                self.breaker.record_failure()
                raise _Transient(BAD_RESPONSE)
            self.breaker.record_success()
            return Availability(sku=sku, quantity=quantity, available=available)
        if code in (400, 404):
            # Склад жив и ответил по контракту: это не сбой зависимости.
            self.breaker.record_success()
            raise BadRequest() if code == 400 else UnknownSku()
        self.breaker.record_failure()
        # 503 и прочие 5xx повторяем; остальные коды вне контракта - нет.
        if code >= 500:
            raise _Transient(UNAVAILABLE)
        return Availability(sku=sku, quantity=quantity, available=None, reason=BAD_RESPONSE)


class _Transient(Exception):
    def __init__(self, reason: str):
        self.reason = reason
