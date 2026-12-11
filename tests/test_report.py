"""Тесты отчёта и обработчика запросов."""

from __future__ import annotations

import json

import httpx

from app.handlers.requests import make_probe_handler
from app.jobs.probe import ProbeResult
from app.jobs.report import build_report, is_degraded


def test_report_contains_probe_summary():
    results = [
        ProbeResult("a", True, 12.0),
        ProbeResult("b", False, 100.0, error="timeout"),
    ]

    report = build_report(results)

    assert report["probes"]["total"] == 2
    assert report["probes"]["available"] == 1
    assert report["probes"]["failed"] == ["b"]
    assert "jobs" not in report


def test_report_includes_failing_jobs():
    stats = {
        "probe": {"runs": 5, "failures": 0, "last_error": None},
        "report": {"runs": 2, "failures": 1, "last_error": "RuntimeError: boom"},
    }

    report = build_report([], stats)

    assert report["failing_jobs"] == ["report"]
    assert is_degraded(report) is True


def test_report_without_problems_is_not_degraded():
    stats = {"probe": {"runs": 1, "failures": 0, "last_error": None}}
    report = build_report([ProbeResult("a", True, 1.0)], stats)

    assert is_degraded(report) is False


def test_degraded_when_endpoint_unavailable():
    report = build_report([ProbeResult("a", False, 1.0, error="http 500")])

    assert is_degraded(report) is True


async def test_handler_publishes_summary():
    published: list[tuple[str, bytes]] = []

    async def publish(subject: str, payload: bytes) -> None:
        published.append((subject, payload))

    async def transport(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    handler = make_probe_handler(
        httpx.AsyncClient(transport=httpx.MockTransport(transport)),
        publish=publish,
        results_subject="jobs.results",
        concurrency=2,
        timeout_seconds=1,
    )

    await handler({"request_id": "r-7", "endpoints": {"eu-1": "https://eu-1/h"}})

    assert len(published) == 1
    subject, body = published[0]
    assert subject == "jobs.results"
    summary = json.loads(body)
    assert summary["available"] == 1
    assert summary["request_id"] == "r-7"


async def test_handler_rejects_empty_endpoints():
    """Некорректный запрос — ошибка контракта: обработчик её поднимает."""

    async def publish(subject: str, payload: bytes) -> None:  # pragma: no cover
        pass

    handler = make_probe_handler(
        httpx.AsyncClient(),
        publish=publish,
        results_subject="jobs.results",
        concurrency=1,
        timeout_seconds=1,
    )

    for payload in ({}, {"endpoints": {}}, {"endpoints": {"a": 1}}):
        try:
            await handler(payload)
        except ValueError:
            continue
        raise AssertionError(f"payload {payload} должен быть отклонён")
