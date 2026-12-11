"""Тесты параллельной проверки площадок."""

from __future__ import annotations

import asyncio
import time

import httpx
import pytest

from app.jobs.probe import ProbeResult, probe, probe_all, summarize


class AsyncMockTransport(httpx.AsyncBaseTransport):
    """Асинхронный транспорт для тестов: MockTransport не умеет async-хендлеры."""

    def __init__(self, handler, delays: dict[str, float] | None = None) -> None:
        super().__init__()
        self._handler = handler
        self._delays = delays or {}

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        delay = self._delays.get(request.url.host or "", 0)
        if delay:
            await asyncio.sleep(delay)
        return await self._handler(request)


def make_client(handler, *, delays: dict[str, float] | None = None) -> httpx.AsyncClient:
    """Клиент с подменённым транспортом: сеть в тестах не нужна."""
    return httpx.AsyncClient(transport=AsyncMockTransport(handler, delays))


async def test_probe_reports_success_and_latency():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    async with make_client(handler) as client:
        result = await probe(
            client, "eu-1", "https://eu-1.example/health", timeout_seconds=1
        )

    assert result.ok is True
    assert result.status_code == 200
    assert result.error is None
    assert result.latency_ms >= 0


async def test_probe_marks_http_error_as_unavailable():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    async with make_client(handler) as client:
        result = await probe(
            client, "eu-1", "https://eu-1.example/health", timeout_seconds=1
        )

    assert result.ok is False
    assert result.status_code == 503
    assert result.error == "http 503"


async def test_probe_returns_error_instead_of_raising():
    """Сетевая ошибка не должна выходить наружу: проверка — не исключение."""

    async def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    async with make_client(handler) as client:
        result = await probe(
            client, "eu-2", "https://eu-2.example/health", timeout_seconds=1
        )

    assert result.ok is False
    assert result.error is not None
    assert "ConnectError" in result.error


async def test_timeout_is_reported_and_does_not_affect_others():
    """Таймаут одной площадки не отменяет результаты остальных."""

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "slow.example":
            raise httpx.ReadTimeout("too slow", request=request)
        return httpx.Response(200)

    targets = {"fast": "https://fast.example/h", "slow": "https://slow.example/h"}

    async with make_client(handler) as client:
        results = await probe_all(client, targets, concurrency=2, timeout_seconds=0.05)

    by_name = {result.name: result for result in results}
    assert by_name["fast"].ok is True
    assert by_name["slow"].ok is False
    assert by_name["slow"].error == "timeout"


async def test_probe_all_is_parallel_not_sequential():
    """Три узла по 0.1 с должны уложиться в ~0.1 с, а не в 0.3 с."""

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    targets = {name: f"https://{name}.example/h" for name in ("a", "b", "c")}
    delays = {"a.example": 0.1, "b.example": 0.1, "c.example": 0.1}

    async with make_client(handler, delays=delays) as client:
        started = time.perf_counter()
        results = await probe_all(client, targets, concurrency=3, timeout_seconds=1)
        elapsed = time.perf_counter() - started

    assert all(result.ok for result in results)
    assert elapsed < 0.25, f"опрос шёл последовательно: {elapsed:.3f}s"


async def test_concurrency_limit_is_respected():
    in_flight = 0
    max_in_flight = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        await asyncio.sleep(0.02)
        in_flight -= 1
        return httpx.Response(200)

    targets = {f"n{i}": f"https://n{i}.example/h" for i in range(6)}

    async with make_client(handler) as client:
        await probe_all(client, targets, concurrency=2, timeout_seconds=1)

    assert max_in_flight == 2


async def test_empty_targets():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    async with make_client(handler) as client:
        assert await probe_all(client, {}, concurrency=1, timeout_seconds=1) == []


async def test_invalid_concurrency_is_rejected():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    async with make_client(handler) as client:
        with pytest.raises(ValueError):
            await probe_all(client, {"a": "https://a/"}, concurrency=0)


def test_summarize_counts_failures_and_median():
    results = [
        ProbeResult("a", True, 10.0),
        ProbeResult("b", True, 30.0),
        ProbeResult("c", False, 100.0, error="timeout"),
    ]

    summary = summarize(results)

    assert summary["total"] == 3
    assert summary["available"] == 2
    assert summary["failed"] == ["c"]
    assert summary["median_latency_ms"] == 30.0
    assert summary["slowest"] == "c"


def test_summarize_handles_empty_list():
    summary = summarize([])

    assert summary["total"] == 0
    assert summary["median_latency_ms"] is None
    assert summary["slowest"] is None
