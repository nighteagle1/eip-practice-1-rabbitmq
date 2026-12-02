"""Bulkhead: ограничение числа одновременных вызовов склада."""
import asyncio
from contextlib import asynccontextmanager


class BulkheadFull(Exception):
    pass


class Bulkhead:
    def __init__(self, slots: int, max_wait: float):
        self.slots = slots
        self.max_wait = max_wait
        self._sem = asyncio.Semaphore(slots)

    @property
    def in_use(self) -> int:
        return self.slots - self._sem._value

    @asynccontextmanager
    async def slot(self):
        try:
            async with asyncio.timeout(self.max_wait):
                await self._sem.acquire()
        except TimeoutError:
            raise BulkheadFull() from None
        try:
            yield
        finally:
            self._sem.release()
