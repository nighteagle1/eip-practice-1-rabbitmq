import asyncio
import time

import httpx

URL = "/v1/parts/P-42/availability"


def json_handler(available=True, calls=None):
    def h(request):
        if calls is not None:
            calls.append(request)
        return httpx.Response(200, json={"sku": "P-42", "quantity": 3, "available": available})
    return h


async def test_available(api):
    calls = []
    _, client = api(json_handler(True, calls))
    r = await client.get(URL, params={"quantity": 3})
    assert r.status_code == 200
    assert r.json()["status"] == "available" and r.json()["available"] is True
    assert calls[0].url.params["quantity"] == "3"
    assert calls[0].url.path == "/v1/parts/P-42/availability"


async def test_insufficient(api):
    _, client = api(json_handler(False))
    r = await client.get(URL, params={"quantity": 3})
    assert r.status_code == 200 and r.json()["status"] == "insufficient"


async def test_unknown_sku_404_not_retried(api):
    calls = []
    _, client = api(lambda req: (calls.append(1), httpx.Response(404))[1])
    r = await client.get(URL, params={"quantity": 3})
    assert r.status_code == 404 and len(calls) == 1


async def test_warehouse_400_not_retried(api):
    calls = []
    _, client = api(lambda req: (calls.append(1), httpx.Response(400))[1])
    r = await client.get(URL, params={"quantity": 3})
    assert r.status_code == 400 and len(calls) == 1


async def test_local_validation_does_not_call_warehouse(api):
    calls = []
    _, client = api(json_handler(True, calls))
    assert (await client.get(URL, params={"quantity": 0})).status_code == 400
    assert (await client.get("/v1/parts/bad sku/availability", params={"quantity": 1})).status_code == 400
    assert (await client.get(URL)).status_code == 422
    assert calls == []


async def test_503_retried_then_unknown(api):
    calls = []
    _, client = api(lambda req: (calls.append(1), httpx.Response(503))[1])
    r = await client.get(URL, params={"quantity": 3})
    assert r.status_code == 200
    assert r.json()["status"] == "unknown" and r.json()["available"] is None
    assert r.json()["reason"] == "warehouse_unavailable"
    assert len(calls) == 3


async def test_retry_recovers(api):
    calls = []

    def handler(req):
        calls.append(1)
        if len(calls) < 3:
            return httpx.Response(503)
        return httpx.Response(200, json={"sku": "P-42", "quantity": 3, "available": True})
    _, client = api(handler)
    r = await client.get(URL, params={"quantity": 3})
    assert r.json()["status"] == "available" and len(calls) == 3


async def test_timeout_gives_unknown_within_budget(api):
    async def handler(req):
        await asyncio.sleep(10)
    _, client = api(handler, attempt_timeout=0.1, total_budget=0.5)
    t = time.monotonic()
    r = await client.get(URL, params={"quantity": 3})
    assert r.json()["status"] == "unknown" and r.json()["reason"] == "timeout"
    assert time.monotonic() - t < 0.8


async def test_bad_response_body(api):
    _, client = api(lambda req: httpx.Response(200, json={"oops": 1}), max_attempts=1)
    r = await client.get(URL, params={"quantity": 3})
    assert r.json()["reason"] == "bad_response"


async def test_circuit_opens_and_skips_warehouse(api):
    calls = []
    app, client = api(lambda req: (calls.append(1), httpx.Response(503))[1],
                 max_attempts=1, breaker_threshold=3)
    for _ in range(3):
        await client.get(URL, params={"quantity": 3})
    assert app.state.warehouse.breaker.state == "open"
    n = len(calls)
    r = await client.get(URL, params={"quantity": 3})
    assert r.json()["reason"] == "circuit_open" and len(calls) == n


async def test_circuit_half_open_probe_recovers(api):
    from app.circuit_breaker import CircuitBreaker
    now = [0.0]
    b = CircuitBreaker(2, 30, clock=lambda: now[0])
    b.record_failure(); b.record_failure()
    assert b.state == "open" and not b.allow()
    now[0] = 31
    assert b.state == "half_open"
    assert b.allow() and not b.allow()   # только один пробный вызов
    b.record_failure()
    assert b.state == "open"
    now[0] = 62
    assert b.allow()
    b.record_success()
    assert b.state == "closed"


async def test_bulkhead_rejects_when_full(api):
    async def handler(req):
        await asyncio.sleep(0.3)
        return httpx.Response(200, json={"available": True})
    _, client = api(handler, bulkhead_slots=2, attempt_timeout=1.0, total_budget=1.0)
    rs = await asyncio.gather(*[client.get(URL, params={"quantity": 1}) for _ in range(4)])
    reasons = sorted(r.json().get("reason") or "ok" for r in rs)
    assert reasons == ["ok", "ok", "overloaded", "overloaded"]


async def test_order_view_works_while_warehouse_hangs(api):
    async def handler(req):
        await asyncio.sleep(10)
    _, client = api(handler, bulkhead_slots=3, attempt_timeout=1.0, total_budget=2.0)
    pending = [asyncio.create_task(client.get(URL, params={"quantity": 1})) for _ in range(10)]
    await asyncio.sleep(0.05)
    t = time.monotonic()
    r = await client.get("/v1/orders/R-1001")
    assert r.status_code == 200 and r.json()["id"] == "R-1001"
    assert time.monotonic() - t < 0.1
    assert (await client.get("/v1/orders/NOPE")).status_code == 404
    for p in pending:
        p.cancel()
    await asyncio.gather(*pending, return_exceptions=True)


async def test_health(api):
    _, client = api(json_handler())
    assert (await client.get("/health/live")).status_code == 200
    r = await client.get("/health/ready")
    assert r.status_code == 200 and r.json()["warehouse_breaker"] == "closed"
