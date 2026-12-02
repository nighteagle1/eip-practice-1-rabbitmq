import httpx
import pytest

from app.config import Settings
from app.main import create_app


def make_app(handler, **overrides):
    base = dict(base_url="http://warehouse", attempt_timeout=0.2, total_budget=1.0,
                max_attempts=3, retry_base_delay=0.01, bulkhead_slots=3,
                bulkhead_wait=0.01, breaker_threshold=3, breaker_reset=30.0)
    base.update(overrides)
    return create_app(Settings(**base), transport=httpx.MockTransport(handler))


@pytest.fixture
def api():
    def factory(handler, **overrides):
        app = make_app(handler, **overrides)
        return app, httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                      base_url="http://svc")
    return factory
