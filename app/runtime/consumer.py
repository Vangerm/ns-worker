"""Обработка сообщений JetStream: подтверждение, повтор, dead letter.

Проблема, которую решает модуль: `msg.ack()` до обработки теряет сообщение
при падении процесса, а бесконечный `nak()` кладёт очередь — «ядовитое»
сообщение крутится вечно. Здесь попытки ограничены счётчиком доставок,
после чего сообщение уходит в dead letter и подтверждается.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol

logger = logging.getLogger(__name__)

Payload = dict[str, Any]
Handler = Callable[[Payload], Awaitable[None]]
Publisher = Callable[[str, bytes], Awaitable[None]]


class Outcome(StrEnum):
    """Чем закончилась обработка сообщения."""

    PROCESSED = "processed"
    RETRY = "retry"
    DEAD = "dead"


@dataclass(frozen=True)
class DeliveryPolicy:
    """Сколько раз пробуем и с какой задержкой возвращаем сообщение в очередь."""

    max_attempts: int = 3
    base_delay_seconds: float = 0.1
    max_delay_seconds: float = 5.0

    def delay_for(self, attempt: int) -> float:
        """Экспоненциальная задержка: 0.1, 0.2, 0.4… с потолком."""
        exponent = max(0, attempt - 1)
        return min(self.base_delay_seconds * (2**exponent), self.max_delay_seconds)


class Message(Protocol):
    """Минимальный контракт сообщения NATS, нужный обработчику."""

    data: bytes
    subject: str

    @property
    def num_delivered(self) -> int: ...

    async def ack(self) -> None: ...

    async def nak(self, *, delay: float | None = None) -> None: ...


class JsonDecodeError(ValueError):
    """Тело сообщения не разбирается — повтор не поможет."""


async def process_message(
    message: Message,
    handler: Handler,
    *,
    policy: DeliveryPolicy,
    dead_letter_subject: str | None = None,
    publish: Publisher | None = None,
) -> Outcome:
    """Обработать сообщение и решить его судьбу.

    Возвращает исход, чтобы вызывающий цикл мог вести счётчики: обработан,
    отложен, отправлен в dead letter.
    """
    try:
        payload = json.loads(message.data)
    except json.JSONDecodeError as exc:
        # Битое тело не станет валидным от повтора: сразу в dead letter.
        logger.error("invalid json in %s: %s", message.subject, exc)
        await _dead_letter(
            message, policy, dead_letter_subject, publish, reason="invalid json"
        )
        return Outcome.DEAD

    try:
        await handler(payload)
    except Exception as exc:  # noqa: BLE001 - любая ошибка обработчика = повтор
        attempt = message.num_delivered
        if attempt >= policy.max_attempts:
            logger.error(
                "message dropped after %s attempts: %s", attempt, exc, exc_info=True
            )
            await _dead_letter(
                message, policy, dead_letter_subject, publish, reason=str(exc)
            )
            return Outcome.DEAD

        delay = policy.delay_for(attempt)
        logger.warning(
            "message will be retried in %.2fs (attempt %s/%s): %s",
            delay,
            attempt,
            policy.max_attempts,
            exc,
        )
        await message.nak(delay=delay)
        return Outcome.RETRY

    await message.ack()
    return Outcome.PROCESSED


async def _dead_letter(
    message: Message,
    policy: DeliveryPolicy,
    subject: str | None,
    publish: Publisher | None,
    *,
    reason: str,
) -> None:
    """Сохранить сообщение в dead letter и подтвердить, чтобы оно не крутилось."""
    if subject and publish is not None:
        envelope = json.dumps(
            {
                "source_subject": message.subject,
                "reason": reason,
                "attempts": message.num_delivered,
                "payload": message.data.decode("utf-8", errors="replace"),
            }
        ).encode()
        await publish(subject, envelope)
    await message.ack()
