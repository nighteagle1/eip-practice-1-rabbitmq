"""Настройки клиента склада. Значения читаются из переменных окружения."""
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    # Базовый адрес внешнего склада (в контракте не зафиксирован).
    base_url: str = "http://localhost:9000"
    # Timeout одной попытки, с.
    attempt_timeout: float = 1.5
    # Общий бюджет времени на проверку наличия (все попытки и паузы), с.
    # Именно столько максимум ждёт пользователь.
    total_budget: float = 4.0
    # Retry: максимум попыток и базовая пауза (растёт вдвое с jitter), с.
    max_attempts: int = 3
    retry_base_delay: float = 0.2
    # Bulkhead: слоты под вызовы склада и время ожидания свободного слота, с.
    bulkhead_slots: int = 20
    bulkhead_wait: float = 0.1
    # Circuit Breaker: ошибок подряд до размыкания и пауза в Open, с.
    breaker_threshold: int = 5
    breaker_reset: float = 30.0

    @classmethod
    def from_env(cls) -> "Settings":
        d = cls()
        return cls(
            base_url=os.getenv("WAREHOUSE_BASE_URL", d.base_url),
            attempt_timeout=float(os.getenv("WAREHOUSE_ATTEMPT_TIMEOUT", d.attempt_timeout)),
            total_budget=float(os.getenv("WAREHOUSE_TOTAL_BUDGET", d.total_budget)),
            max_attempts=int(os.getenv("WAREHOUSE_MAX_ATTEMPTS", d.max_attempts)),
            retry_base_delay=float(os.getenv("WAREHOUSE_RETRY_BASE_DELAY", d.retry_base_delay)),
            bulkhead_slots=int(os.getenv("WAREHOUSE_BULKHEAD_SLOTS", d.bulkhead_slots)),
            bulkhead_wait=float(os.getenv("WAREHOUSE_BULKHEAD_WAIT", d.bulkhead_wait)),
            breaker_threshold=int(os.getenv("WAREHOUSE_BREAKER_THRESHOLD", d.breaker_threshold)),
            breaker_reset=float(os.getenv("WAREHOUSE_BREAKER_RESET", d.breaker_reset)),
        )
