"""Обработчик входящих запросов на проверку площадок.

Схема простая: бот или админка публикует запрос на конкретные узлы,
воркер проверяет их и публикует результат обратно. Валидация тела — часть
контракта: некорректный запрос не должен ретраиться бесконечно.
"""

from __future__ import annotations

import logging
from typing import Any

import httpx

from app.jobs.probe import probe_all, summarize
from app.runtime.consumer import Handler, Publisher

logger = logging.getLogger(__name__)


def make_probe_handler(
    client: httpx.AsyncClient,
    *,
    publish: Publisher,
    results_subject: str,
    concurrency: int,
    timeout_seconds: float,
) -> Handler:
    """Собрать обработчик: проверка узлов из запроса и публикация результата."""

    async def handle(payload: dict[str, Any]) -> None:
        endpoints = payload.get("endpoints")
        if not isinstance(endpoints, dict) or not endpoints:
            raise ValueError("payload.endpoints must be a non-empty object")
        if not all(
            isinstance(name, str) and isinstance(url, str)
            for name, url in endpoints.items()
        ):
            raise ValueError("endpoints must map name -> url")

        results = await probe_all(
            client, endpoints, concurrency=concurrency, timeout_seconds=timeout_seconds
        )
        report = summarize(results)
        report["request_id"] = payload.get("request_id")

        await publish(results_subject, _encode(report))
        logger.info(
            "probe request done: %s/%s available",
            report["available"],
            report["total"],
        )

    return handle


def _encode(payload: dict[str, Any]) -> bytes:
    import json

    return json.dumps(payload, ensure_ascii=False).encode()
