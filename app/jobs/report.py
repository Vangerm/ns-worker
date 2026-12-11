"""Отчёт о состоянии площадок и задачах воркера."""

from __future__ import annotations

from typing import Any

from app.jobs.probe import ProbeResult, summarize


def build_report(
    results: list[ProbeResult],
    job_stats: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Собрать отчёт для публикации в событие.

    Отчёт — словарь, а не строка: подписчик сам решает, отправлять его
    в Telegram, писать в лог или класть в метрики.
    """
    report: dict[str, Any] = {"probes": summarize(results)}
    if job_stats is not None:
        report["jobs"] = job_stats
        report["failing_jobs"] = [
            name
            for name, stats in job_stats.items()
            if stats.get("failures") and stats.get("last_error")
        ]
    return report


def is_degraded(report: dict[str, Any]) -> bool:
    """Деградация: есть недоступные площадки или падающая задача."""
    probes = report.get("probes", {})
    failed = probes.get("failed") or []
    return bool(failed) or bool(report.get("failing_jobs"))
