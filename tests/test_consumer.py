"""Тесты обработки сообщений: ack, повтор с задержкой, dead letter."""

from __future__ import annotations

import json

import pytest

from app.runtime.consumer import DeliveryPolicy, Outcome, process_message


class FakeMessage:
    """Минимальная реализация контракта Message для тестов."""

    def __init__(
        self, payload, *, attempts: int = 1, subject: str = "jobs.requests"
    ):
        self.data = (
            payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        )
        self.subject = subject
        self.num_delivered = attempts
        self.acked = False
        self.nak_delay: float | None = None
        self.nak_calls = 0

    async def ack(self) -> None:
        self.acked = True

    async def nak(self, *, delay: float | None = None) -> None:
        self.nak_calls += 1
        self.nak_delay = delay


class Published:
    def __init__(self) -> None:
        self.messages: list[tuple[str, bytes]] = []

    async def __call__(self, subject: str, payload: bytes) -> None:
        self.messages.append((subject, payload))


async def test_successful_handling_acks():
    seen = []

    async def handler(payload):
        seen.append(payload)

    message = FakeMessage({"endpoints": {"a": "https://a/"}})

    outcome = await process_message(message, handler, policy=DeliveryPolicy())

    assert outcome is Outcome.PROCESSED
    assert message.acked is True
    assert message.nak_calls == 0
    assert seen == [{"endpoints": {"a": "https://a/"}}]


async def test_failure_is_retried_with_backoff():
    async def handler(payload):
        raise RuntimeError("temporary")

    message = FakeMessage({"x": 1}, attempts=1)

    outcome = await process_message(
        message, handler, policy=DeliveryPolicy(max_attempts=3, base_delay_seconds=0.1)
    )

    assert outcome is Outcome.RETRY
    assert message.acked is False
    assert message.nak_delay == pytest.approx(0.1)


async def test_backoff_grows_and_is_capped():
    policy = DeliveryPolicy(base_delay_seconds=0.1, max_delay_seconds=0.3)

    assert policy.delay_for(1) == pytest.approx(0.1)
    assert policy.delay_for(2) == pytest.approx(0.2)
    assert policy.delay_for(3) == pytest.approx(0.3)
    assert policy.delay_for(9) == pytest.approx(0.3)


async def test_last_attempt_goes_to_dead_letter():
    """После исчерпания попыток сообщение публикуется в DLQ и подтверждается."""
    publish = Published()

    async def handler(payload):
        raise ValueError("permanent")

    message = FakeMessage({"x": 1}, attempts=3)

    outcome = await process_message(
        message,
        handler,
        policy=DeliveryPolicy(max_attempts=3),
        dead_letter_subject="jobs.dead",
        publish=publish,
    )

    assert outcome is Outcome.DEAD
    assert message.acked is True
    assert message.nak_calls == 0
    assert len(publish.messages) == 1

    subject, body = publish.messages[0]
    assert subject == "jobs.dead"
    envelope = json.loads(body)
    assert envelope["reason"] == "permanent"
    assert envelope["attempts"] == 3
    assert envelope["source_subject"] == "jobs.requests"


async def test_invalid_json_goes_to_dead_letter_immediately():
    """Повтор не исправит битое тело — сразу DLQ, без ретраев."""
    publish = Published()

    async def handler(payload):  # pragma: no cover - не должен вызываться
        raise AssertionError("handler must not be called")

    message = FakeMessage(b"{not json")

    outcome = await process_message(
        message,
        handler,
        policy=DeliveryPolicy(max_attempts=3),
        dead_letter_subject="jobs.dead",
        publish=publish,
    )

    assert outcome is Outcome.DEAD
    assert message.acked is True
    assert message.nak_calls == 0
    assert json.loads(publish.messages[0][1])["reason"] == "invalid json"


async def test_dead_letter_without_publisher_still_acks():
    """DLQ не настроена — сообщение всё равно подтверждается, а не крутится вечно."""

    async def handler(payload):
        raise RuntimeError("boom")

    message = FakeMessage({"x": 1}, attempts=5)

    outcome = await process_message(
        message, handler, policy=DeliveryPolicy(max_attempts=2)
    )

    assert outcome is Outcome.DEAD
    assert message.acked is True


async def test_handler_receives_parsed_payload():
    received = {}

    async def handler(payload):
        received.update(payload)

    message = FakeMessage({"request_id": "r-1", "endpoints": {}})

    await process_message(message, handler, policy=DeliveryPolicy())

    assert received == {"request_id": "r-1", "endpoints": {}}
