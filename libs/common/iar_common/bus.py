"""Kafka event bus: JSON producer + at-least-once batch consumer with DLQ.

Partitioning: alerts and incidents are keyed by *service*, so every event for one
service lands on the same partition (ordered, and correlated alerts are handled by
one consumer at a time) while different services spread across partitions.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError

from .logging import get_logger

log = get_logger(__name__)


class Topics:
    ALERTS = "alerts.normalized"
    P1 = "incidents.p1"
    P2 = "incidents.p2"
    P3 = "incidents.p3"
    CRITIC = "incidents.critic"

    @staticmethod
    def for_severity(severity: str) -> str:
        return {"P1": Topics.P1, "P2": Topics.P2}.get(severity, Topics.P3)


def _default(o: Any) -> Any:
    if hasattr(o, "isoformat"):
        return o.isoformat()
    if hasattr(o, "model_dump"):
        return o.model_dump(mode="json")
    return str(o)


Handler = Callable[[dict[str, Any]], Awaitable[None]]


class EventBus:
    def __init__(self, bootstrap: str, client_id: str):
        self.bootstrap = bootstrap
        self.client_id = client_id
        self._producer: AIOKafkaProducer | None = None
        self._consumers: list[AIOKafkaConsumer] = []
        self._stopping = asyncio.Event()

    async def start(self, attempts: int = 60) -> None:
        for i in range(1, attempts + 1):
            try:
                producer = AIOKafkaProducer(
                    bootstrap_servers=self.bootstrap,
                    client_id=self.client_id,
                    acks="all",
                    enable_idempotence=True,
                    linger_ms=5,
                    value_serializer=lambda v: json.dumps(v, default=_default).encode(),
                    key_serializer=lambda k: k.encode() if k else None,
                )
                await producer.start()
                self._producer = producer
                log.info("kafka.producer_started", bootstrap=self.bootstrap)
                return
            except KafkaError as exc:
                log.warning("kafka.connect_retry", attempt=i, error=str(exc))
                await asyncio.sleep(2)
        raise RuntimeError("could not connect to Kafka")

    @property
    def ready(self) -> bool:
        return self._producer is not None

    async def publish(self, topic: str, value: dict[str, Any], key: str | None = None) -> None:
        if not self._producer:
            raise RuntimeError("producer not started")
        await self._producer.send_and_wait(topic, value=value, key=key)

    async def consume(
        self,
        topics: list[str],
        group_id: str,
        handler: Handler,
        concurrency: int = 4,
        max_attempts: int = 3,
    ) -> None:
        """Consume forever. Each batch is processed concurrently, then offsets are committed
        (at-least-once). Messages that keep failing go to `<topic>.dlq`."""
        consumer = None
        for i in range(1, 61):
            try:
                consumer = AIOKafkaConsumer(
                    *topics,
                    bootstrap_servers=self.bootstrap,
                    group_id=group_id,
                    client_id=self.client_id,
                    enable_auto_commit=False,
                    auto_offset_reset="earliest",
                    value_deserializer=lambda b: json.loads(b.decode()),
                    max_poll_interval_ms=600_000,
                )
                await consumer.start()
                break
            except KafkaError as exc:
                log.warning("kafka.consumer_retry", attempt=i, error=str(exc))
                await asyncio.sleep(2)
        if consumer is None:
            raise RuntimeError("could not start Kafka consumer")
        self._consumers.append(consumer)
        log.info("kafka.consumer_started", topics=topics, group=group_id)
        sem = asyncio.Semaphore(concurrency)

        async def run_one(msg) -> None:
            async with sem:
                for attempt in range(1, max_attempts + 1):
                    try:
                        await handler(msg.value)
                        return
                    except Exception as exc:  # noqa: BLE001
                        log.exception("kafka.handler_failed", topic=msg.topic, attempt=attempt, error=str(exc))
                        await asyncio.sleep(min(2**attempt, 10))
                try:
                    await self.publish(f"{msg.topic}.dlq", {"payload": msg.value, "error": "max attempts exceeded"})
                except Exception:  # noqa: BLE001
                    log.exception("kafka.dlq_publish_failed")

        try:
            while not self._stopping.is_set():
                batches = await consumer.getmany(timeout_ms=1000, max_records=concurrency * 2)
                msgs = [m for part in batches.values() for m in part]
                if not msgs:
                    continue
                await asyncio.gather(*(run_one(m) for m in msgs))
                await consumer.commit()
        finally:
            await consumer.stop()

    async def lag(self) -> int:
        """Total consumer lag across this bus's consumers (used as the executor scaling signal)."""
        total = 0
        for c in self._consumers:
            for tp in c.assignment():
                try:
                    end = (await c.end_offsets([tp]))[tp]
                    pos = await c.position(tp)
                    total += max(0, end - pos)
                except Exception:  # noqa: BLE001
                    pass
        return total

    async def stop(self) -> None:
        self._stopping.set()
        if self._producer:
            await self._producer.stop()
