"""Обвязка NATS: подключение, публикация и цикл чтения JetStream."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import nats
from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.js import JetStreamContext

from app.runtime.consumer import (
    DeliveryPolicy,
    Handler,
    Message,
    Publisher,
    process_message,
)

logger = logging.getLogger(__name__)


class NatsMessage:
    """Адаптер: доменный код не зависит от объекта библиотеки.

    Благодаря этому обработка сообщений тестируется на фейках, без NATS.
    """

    __slots__ = ("_msg",)

    def __init__(self, msg: Msg) -> None:
        self._msg = msg

    @property
    def data(self) -> bytes:
        return self._msg.data

    @property
    def subject(self) -> str:
        return self._msg.subject

    @property
    def num_delivered(self) -> int:
        metadata = self._msg.metadata
        return metadata.num_delivered if metadata is not None else 1

    async def ack(self) -> None:
        await self._msg.ack()

    async def nak(self, *, delay: float | None = None) -> None:
        await self._msg.nak(delay=delay)


class _WrappedMessage(Message):
    """Протокольное сужение: обработчику нужны только эти четыре свойства."""

    def __init__(self, inner: NatsMessage) -> None:
        self._inner = inner

    data = property(lambda self: self._inner.data)
    subject = property(lambda self: self._inner.subject)
    num_delivered = property(lambda self: self._inner.num_delivered)

    async def ack(self) -> None:
        await self._inner.ack()

    async def nak(self, *, delay: float | None = None) -> None:
        await self._inner.nak(delay=delay)


async def connect(url: str) -> tuple[Client, JetStreamContext]:
    """Подключиться к NATS с переподключением и ограниченными попытками."""
    client = await nats.connect(
        servers=[url],
        max_reconnect_attempts=-1,
        reconnect_time_wait=2,
        error_cb=_on_error,
        disconnected_cb=_on_disconnected,
        reconnected_cb=_on_reconnected,
    )
    return client, client.jetstream()


def make_publisher(js: JetStreamContext) -> Publisher:
    async def publish(subject: str, payload: bytes) -> None:
        await js.publish(subject, payload)

    return publish


async def consume(
    js: JetStreamContext,
    *,
    subject: str,
    durable: str,
    handler: Handler,
    policy: DeliveryPolicy,
    dead_letter_subject: str | None,
    publish: Publisher,
    stop: asyncio.Event,
    batch: int = 10,
    fetch_timeout: float = 1.0,
) -> dict[str, int]:
    """Читать сообщения пачками, пока не попросят остановиться.

    Возвращает счётчики по исходам — их пишет в лог и в отчёт вызывающий код.
    """
    counters = {"processed": 0, "retry": 0, "dead": 0}
    subscription = await js.pull_subscribe(subject, durable=durable)

    while not stop.is_set():
        try:
            messages = await subscription.fetch(batch, timeout=fetch_timeout)
        except TimeoutError:
            continue
        except Exception:  # noqa: BLE001 - обрыв соединения не должен убивать цикл
            logger.exception("fetch failed, retrying")
            await asyncio.sleep(1)
            continue

        for raw in messages:
            outcome = await process_message(
                _WrappedMessage(NatsMessage(raw)),
                handler,
                policy=policy,
                dead_letter_subject=dead_letter_subject,
                publish=publish,
            )
            counters[outcome.value] += 1

    await subscription.unsubscribe()
    return counters


async def _on_error(exc: Exception) -> None:
    logger.error("nats error: %s", exc)


async def _on_disconnected() -> None:
    logger.warning("nats disconnected, reconnecting")


async def _on_reconnected() -> None:
    logger.info("nats reconnected")


def describe(connection: Client) -> dict[str, Any]:
    """Короткая сводка о соединении — для лога при старте."""
    return {
        "connected_url": connection.connected_url,
        "server_name": connection.connected_server_version,
    }
