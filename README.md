# Практики по Шаблонам интеграции
Каждая практика выполняется в отдельной ветке и затем выставляетя PR в ветку main

## Практика 3. Сервис заявок и медленный склад

Python + FastAPI. Операции: проверка наличия запчастей и просмотр заявки по номеру.
Защита от медленного склада: Bulkhead, Circuit Breaker, Timeout, Retry (см. `app/`).

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt
cp .env.example .env   # или задать переменные окружения (WAREHOUSE_BASE_URL и др.)
.venv/Scripts/python -m uvicorn app.main:app --port 8000
.venv/Scripts/python -m pytest
```

- `GET /v1/parts/{sku}/availability?quantity=N` — статусы `available`, `insufficient`, `unknown` (склад не ответил).
- `GET /v1/orders/{id}` — заявка `R-1001`, склад не вызывается.
- `GET /health/live`, `GET /health/ready`.
