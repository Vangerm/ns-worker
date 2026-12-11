"""Точка входа: собираем зависимости и держим процесс живым до сигнала.

Здесь нет бизнес-логики — только склейка: соединения, обработчики, реестр
периодических задач и корректная остановка (SIGTERM → доработать и выйти).
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from functools import partial

import httpx

from app.config import Settings
from app.handlers.requests import make_probe_handler
from app.jobs.probe import probe_all, summarize
from app.jobs.report import build_report, is_degraded
from app.runtime.consumer import DeliveryPolicy
from app.runtime.nats import connect, consume, make_publisher
from app.runtime.scheduler import PeriodicJob, Scheduler

logger = logging.getLogger(__name__)


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=level.upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def get_settings() -> Settings:
    return Settings()


async def run(settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    configure_logging(settings.log_level)

    stop = asyncio.Event()
    _install_signal_handlers(stop)

    async with httpx.AsyncClient() as client:
        nc, js = await connect(settings.nats_url)
        publish = make_publisher(js)
        logger.info("worker started, nats=%s", settings.nats_url)

        handler = make_probe_handler(
            client,
            publish=publish,
            results_subject=settings.subject_results,
            concurrency=settings.probe_concurrency,
            timeout_seconds=settings.probe_timeout_seconds,
        )

        scheduler = Scheduler(
            [
                PeriodicJob(
                    name="probe",
                    func=partial(_probe_job, client, publish, settings),
                    interval_seconds=settings.probe_interval_seconds,
                    jitter=settings.jitter_ratio,
                ),
                PeriodicJob(
                    name="report",
                    func=partial(_report_job, publish, settings, scheduler_holder),
                    interval_seconds=settings.report_interval_seconds,
                    run_immediately=False,
                    jitter=settings.jitter_ratio,
                ),
            ]
        )
        scheduler_holder.append(scheduler)

        consumer_task = asyncio.create_task(
            consume(
                js,
                subject=settings.subject_requests,
                durable=settings.consumer_durable,
                handler=handler,
                policy=DeliveryPolicy(max_attempts=3),
                dead_letter_subject=settings.subject_dead_letter,
                publish=publish,
                stop=stop,
            ),
            name="consumer",
        )

        await scheduler.start()

        try:
            await stop.wait()
        finally:
            logger.info("shutting down")
            await scheduler.stop()
            consumer_task.cancel()
            try:
                counters = await consumer_task
                logger.info("consumer counters: %s", counters)
            except asyncio.CancelledError:
                pass
            await nc.close()


# Планировщик нужен внутри задачи отчёта, но создаётся после неё:
# список-держатель убирает цикл «функция ждёт объект, объект ждёт функцию».
scheduler_holder: list[Scheduler] = []


async def _probe_job(
    client: httpx.AsyncClient,
    publish,
    settings: Settings,
) -> None:
    if not settings.endpoints:
        logger.debug("no endpoints configured, skipping probe")
        return
    results = await probe_all(
        client,
        settings.endpoints,
        concurrency=settings.probe_concurrency,
        timeout_seconds=settings.probe_timeout_seconds,
    )
    report = summarize(results)
    if report["failed"]:
        logger.warning("unavailable endpoints: %s", report["failed"])
    await publish(settings.subject_results, json.dumps(report).encode())


async def _report_job(publish, settings: Settings, holders: list[Scheduler]) -> None:
    scheduler = holders[0] if holders else None
    snapshot = scheduler.snapshot() if scheduler else {}
    report = build_report([], snapshot)
    if is_degraded(report):
        logger.warning("degraded jobs: %s", report.get("failing_jobs"))
    await publish(settings.subject_results, json.dumps(report).encode())


def _install_signal_handlers(stop: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # pragma: no cover - Windows
            signal.signal(sig, lambda *_: stop.set())
