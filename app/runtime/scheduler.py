"""Периодические задачи воркера.

Планировщик намеренно маленький: реестр задач, один asyncio-таск на задачу,
изоляция ошибок и корректная остановка. Никаких «умных» зависимостей между
задачами — если задача ждёт другую, это ошибка проектирования, а не повод
усложнять планировщик.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass

logger = logging.getLogger(__name__)

JobCallable = Callable[[], Awaitable[None]]


@dataclass(frozen=True)
class PeriodicJob:
    """Описание периодической задачи.

    `jitter` — доля интервала, на которую сдвигается запуск. Нужен, когда
    несколько экземпляров сервиса стартуют одновременно: без разброса они
    бьют по внешнему API синхронно.
    """

    name: str
    func: JobCallable
    interval_seconds: float
    run_immediately: bool = True
    jitter: float = 0.0

    def delay(self, rng: random.Random) -> float:
        if self.jitter <= 0:
            return 0.0
        return rng.uniform(0, self.interval_seconds * self.jitter)


@dataclass
class JobStats:
    """Счётчики по задаче — основа для отчёта и метрик."""

    runs: int = 0
    failures: int = 0
    last_duration_ms: float = 0.0
    last_error: str | None = None
    last_run_at: float | None = None
    total_duration_ms: float = 0.0

    def as_dict(self) -> dict[str, float | int | str | None]:
        return {
            "runs": self.runs,
            "failures": self.failures,
            "last_duration_ms": round(self.last_duration_ms, 2),
            "total_duration_ms": round(self.total_duration_ms, 2),
            "last_error": self.last_error,
        }


class Scheduler:
    """Реестр периодических задач.

    Гарантии:
    * падение одной задачи не останавливает остальные;
    * `stop()` ждёт завершения текущего запуска, а не обрывает его на середине;
    * ошибки логируются с именем задачи, а не безымянным трейсбеком.
    """

    def __init__(
        self,
        jobs: Iterable[PeriodicJob],
        *,
        rng: random.Random | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._jobs = list(jobs)
        self._rng = rng or random.Random()
        self._clock = clock
        self._sleep = sleep
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._stop = asyncio.Event()
        self.stats: dict[str, JobStats] = {job.name: JobStats() for job in self._jobs}

    @property
    def jobs(self) -> Sequence[PeriodicJob]:
        return tuple(self._jobs)

    async def start(self) -> None:
        if self._tasks:
            raise RuntimeError("scheduler is already running")
        self._stop.clear()
        for job in self._jobs:
            self._tasks[job.name] = asyncio.create_task(
                self._run_job(job), name=f"job:{job.name}"
            )

    async def stop(self) -> None:
        """Остановить планировщик: задачи получают шанс завершить текущий запуск."""
        self._stop.set()
        tasks = list(self._tasks.values())
        self._tasks.clear()
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _run_job(self, job: PeriodicJob) -> None:
        if not job.run_immediately:
            await self._sleep(self._next_delay(job))

        while not self._stop.is_set():
            await self._execute(job)

            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._next_delay(job))
            except TimeoutError:
                continue
            return

    def _next_delay(self, job: PeriodicJob) -> float:
        return max(0.0, job.interval_seconds + job.delay(self._rng))

    async def _execute(self, job: PeriodicJob) -> None:
        stats = self.stats[job.name]
        started = self._clock()
        try:
            await job.func()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - задача не должна ронять воркер
            stats.failures += 1
            stats.last_error = f"{type(exc).__name__}: {exc}"
            logger.exception("job %s failed", job.name)
        else:
            stats.last_error = None
        finally:
            duration_ms = (self._clock() - started) * 1000
            stats.runs += 1
            stats.last_duration_ms = duration_ms
            stats.total_duration_ms += duration_ms
            stats.last_run_at = started

    def snapshot(self) -> dict[str, dict[str, float | int | str | None]]:
        return {name: stats.as_dict() for name, stats in self.stats.items()}
