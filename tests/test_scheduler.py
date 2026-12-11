"""Тесты планировщика: изоляция ошибок, остановка, счётчики."""

from __future__ import annotations

import asyncio
from dataclasses import FrozenInstanceError

import pytest

from app.runtime.scheduler import JobStats, PeriodicJob, Scheduler


async def test_job_runs_immediately_and_repeats():
    calls = 0

    async def job() -> None:
        nonlocal calls
        calls += 1

    scheduler = Scheduler([PeriodicJob(name="ping", func=job, interval_seconds=0.02)])
    await scheduler.start()
    await asyncio.sleep(0.075)
    await scheduler.stop()

    assert calls >= 3
    assert scheduler.stats["ping"].runs >= 3


async def test_failing_job_does_not_stop_others():
    """Падение одной задачи не должно ронять воркер и соседние задачи."""

    async def broken() -> None:
        raise RuntimeError("boom")

    healthy_calls = 0

    async def healthy() -> None:
        nonlocal healthy_calls
        healthy_calls += 1

    scheduler = Scheduler(
        [
            PeriodicJob(name="broken", func=broken, interval_seconds=0.02),
            PeriodicJob(name="healthy", func=healthy, interval_seconds=0.02),
        ]
    )
    await scheduler.start()
    await asyncio.sleep(0.075)
    await scheduler.stop()

    assert scheduler.stats["broken"].failures >= 2
    assert scheduler.stats["broken"].last_error == "RuntimeError: boom"
    assert healthy_calls >= 3


async def test_stop_is_idempotent_and_cancels_tasks():
    async def job() -> None:
        await asyncio.sleep(10)

    scheduler = Scheduler([PeriodicJob(name="slow", func=job, interval_seconds=1)])
    await scheduler.start()
    await asyncio.sleep(0.01)

    await scheduler.stop()
    await scheduler.stop()

    assert scheduler._tasks == {}


async def test_start_twice_is_rejected():
    async def job() -> None:
        return None

    scheduler = Scheduler([PeriodicJob(name="noop", func=job, interval_seconds=1)])
    await scheduler.start()
    with pytest.raises(RuntimeError):
        await scheduler.start()
    await scheduler.stop()


async def test_jitter_is_capped_by_interval():
    job = PeriodicJob(name="j", func=_noop, interval_seconds=10, jitter=0.2)

    import random

    rng = random.Random(0)
    delays = [job.delay(rng) for _ in range(50)]

    assert all(0 <= delay <= 2.0 for delay in delays)
    assert len(set(delays)) > 1, "джиттер должен давать разные значения"


async def test_stats_dict_is_serializable():
    stats = JobStats(runs=2, failures=1, last_duration_ms=1.23456, total_duration_ms=2.5)
    data = stats.as_dict()

    assert data["runs"] == 2
    assert data["failures"] == 1
    assert data["last_duration_ms"] == 1.23


async def _noop() -> None:
    return None


def test_periodic_job_is_frozen():
    job = PeriodicJob(name="x", func=_noop, interval_seconds=1)
    with pytest.raises(FrozenInstanceError):
        job.name = "y"  # type: ignore[misc]
