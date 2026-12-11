"""Проверка доступности площадок.

Опрос идёт параллельно с ограничением на количество одновременных запросов:
проверка занимает время самого медленного узла, а не сумму задержек.
Отказ одной площадки не влияет на остальные — иначе один лежащий узел
показывает весь парк недоступным.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from dataclasses import dataclass

import httpx


@dataclass(frozen=True)
class ProbeResult:
    """Результат проверки одной площадки."""

    name: str
    ok: bool
    latency_ms: float
    status_code: int | None = None
    error: str | None = None


async def probe(
    client: httpx.AsyncClient,
    name: str,
    url: str,
    *,
    timeout_seconds: float,
) -> ProbeResult:
    """Проверить одну площадку. Никогда не поднимает исключение наружу."""
    started = time.perf_counter()
    try:
        response = await client.get(url, timeout=timeout_seconds)
    except httpx.TimeoutException:
        latency_ms = (time.perf_counter() - started) * 1000
        return ProbeResult(name, False, latency_ms, error="timeout")
    except httpx.HTTPError as exc:
        return ProbeResult(
            name,
            False,
            (time.perf_counter() - started) * 1000,
            error=f"{type(exc).__name__}: {exc}",
        )

    latency_ms = (time.perf_counter() - started) * 1000
    ok = response.status_code < 400
    return ProbeResult(
        name=name,
        ok=ok,
        latency_ms=latency_ms,
        status_code=response.status_code,
        error=None if ok else f"http {response.status_code}",
    )


async def probe_all(
    client: httpx.AsyncClient,
    targets: Mapping[str, str],
    *,
    concurrency: int = 5,
    timeout_seconds: float = 2.0,
) -> list[ProbeResult]:
    """Проверить все площадки параллельно.

    `Semaphore` ограничивает одновременные запросы: без него при сотне узлов
    воркер упирается в файловые дескрипторы и в лимиты внешнего API.
    """
    if concurrency < 1:
        raise ValueError("concurrency must be positive")

    limit = asyncio.Semaphore(concurrency)

    async def guarded(name: str, url: str) -> ProbeResult:
        async with limit:
            return await probe(client, name, url, timeout_seconds=timeout_seconds)

    results = await asyncio.gather(
        *(guarded(name, url) for name, url in targets.items()),
        return_exceptions=False,
    )
    return list(results)


def summarize(results: list[ProbeResult]) -> dict[str, object]:
    """Сводка для отчёта: сколько доступно, кто хуже всех по задержке."""
    total = len(results)
    failed = [result for result in results if not result.ok]
    latencies = sorted(result.latency_ms for result in results if result.ok)
    slowest = max(results, key=lambda result: result.latency_ms, default=None)
    return {
        "total": total,
        "available": total - len(failed),
        "failed": [result.name for result in failed],
        "median_latency_ms": (
            round(latencies[len(latencies) // 2], 2) if latencies else None
        ),
        "slowest": slowest.name if slowest else None,
        "slowest_latency_ms": round(slowest.latency_ms, 2) if slowest else None,
    }
