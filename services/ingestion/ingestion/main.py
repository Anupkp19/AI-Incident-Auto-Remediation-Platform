"""Alert Ingestion Gateway.

Receives alerts from PagerDuty / Zenduty / Datadog / CloudWatch / Alertmanager, standardizes
them, deduplicates in Redis on hash(env + service + condition) with a sliding window so a
cascading-failure alert storm stays one incident (see iar_common/dedup.py), persists every alert in
PostgreSQL *before* enqueueing (zero data loss, transactional-outbox relay), and publishes
to Kafka keyed by service.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Header, HTTPException, Request
from prometheus_client import Counter, Histogram
from redis.asyncio import Redis

from iar_common.bus import EventBus, Topics
from iar_common.config import get_settings
from iar_common.db import Database, Jsonb
from iar_common.dedup import AlertDeduplicator
from iar_common.logging import get_logger
from iar_common.models import NormalizedAlert
from iar_common.service import create_app

from .normalizers import NORMALIZERS

settings = get_settings()
log = get_logger(__name__)
db = Database(settings.database_url, settings.db_pool_min, settings.db_pool_max)
redis = Redis.from_url(settings.redis_url)
bus = EventBus(settings.kafka_bootstrap_servers, "ingestion")
dedup = AlertDeduplicator(redis, settings.dedup_ttl_seconds, settings.dedup_max_window_seconds)

ALERTS_IN = Counter("iar_alerts_received_total", "Alerts received", ["source"])
ALERTS_DEDUP = Counter("iar_alerts_deduplicated_total", "Duplicate alerts suppressed", ["source"])
ALERTS_PUBLISHED = Counter("iar_alerts_published_total", "Alerts published to Kafka")
PAYLOAD_BYTES = Histogram("iar_alert_payload_bytes", "Size of accepted webhook bodies", ["source"],
                          buckets=(512, 2048, 8192, 32768, 131072, 524288, 1048576))
STORM_SIZE = Histogram("iar_alert_storm_size", "Alerts per dedup window when a repeat arrives",
                       buckets=(2, 3, 5, 10, 20, 50, 100, 500))


async def outbox_relay() -> None:
    """Re-publishes alerts that were persisted but not yet published (Kafka outage)."""
    while True:
        await asyncio.sleep(3)
        try:
            rows = await db.fetch("SELECT * FROM alerts WHERE status='pending_publish' AND received_at < now() - interval '3 seconds' LIMIT 100")
            for r in rows:
                await _publish(r["id"], _row_to_event(r))
        except Exception as exc:  # noqa: BLE001
            log.warning("outbox.relay_error", error=str(exc))


def _row_to_event(r: dict[str, Any]) -> dict[str, Any]:
    return {"alert_id": str(r["id"]), "source": r["source"], "service": r["service"], "condition": r["condition"],
            "fingerprint": r["fingerprint"], "severity": r["severity"], "environment": r["environment"], "title": r["title"],
            "description": r["description"], "labels": r["labels"], "fired_at": r["fired_at"].isoformat(),
            "annotations": r.get("annotations") or {}, "context": r.get("context") or {},
            "duplicate": r["status"] == "deduplicated", "dedup_of": r["dedup_of"]}


async def _publish(alert_id: str, event: dict[str, Any]) -> None:
    await bus.publish(Topics.ALERTS, event, key=event["service"])
    await db.execute("UPDATE alerts SET status = CASE WHEN status='pending_publish' THEN 'published' ELSE status END WHERE id=%s", alert_id)
    ALERTS_PUBLISHED.inc()


@asynccontextmanager
async def lifespan(_app):
    await db.connect()
    await bus.start()
    relay = asyncio.create_task(outbox_relay())
    yield
    relay.cancel()
    await bus.stop()
    await db.close()
    await redis.aclose()


async def _redis_ok() -> bool:
    return bool(await redis.ping())


async def _kafka_ok() -> bool:
    return bus.ready


app = create_app("ingestion", lifespan=lifespan,
                 readiness={"postgres": db.ping, "redis": _redis_ok, "kafka": _kafka_ok},
                 description="Alert ingestion, standardization and deduplication")


def _verify_signature(secret: str, body: bytes, signature: str | None) -> None:
    if not secret:
        return
    expected = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    if not signature or not hmac.compare_digest(expected, signature.removeprefix("sha256=")):
        raise HTTPException(401, "invalid webhook signature")


async def ingest(alert: NormalizedAlert) -> dict[str, Any]:
    fp = alert.fingerprint
    ALERTS_IN.labels(alert.source).inc()
    seen = await dedup.check(fp, alert.alert_id)
    first, dedup_of = not seen.duplicate, seen.dedup_of
    status = "pending_publish"
    if seen.duplicate:
        ALERTS_DEDUP.labels(alert.source).inc()
        STORM_SIZE.observe(seen.count)
        status = "deduplicated"
    # persist first (durability), then enqueue
    await db.execute(
        """INSERT INTO alerts (id, source, source_alert_id, service, condition, fingerprint, severity, environment,
                               title, description, labels, annotations, context, raw, fired_at, status, dedup_of)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        alert.alert_id, alert.source, alert.source_alert_id, alert.service, alert.condition, fp, alert.severity.value,
        alert.environment, alert.title, alert.description, Jsonb(alert.labels), Jsonb(alert.annotations),
        Jsonb(alert.context.model_dump(mode="json", exclude_defaults=True)), Jsonb(alert.raw), alert.fired_at,
        "pending_publish" if first else status, dedup_of,
    )
    # the context travels with the event (exclude_defaults keeps the message small)
    event = alert.model_dump(mode="json", exclude={"raw", "context"}) | {
        "context": alert.context.model_dump(mode="json", exclude_defaults=True),
        "fingerprint": fp, "duplicate": not first, "dedup_of": dedup_of, "dedup_count": seen.count}
    try:
        await _publish(alert.alert_id, event)
        if not first:
            await db.execute("UPDATE alerts SET status='deduplicated' WHERE id=%s", alert.alert_id)
    except Exception as exc:  # noqa: BLE001 - outbox relay will retry
        log.warning("ingest.publish_deferred", alert_id=alert.alert_id, error=str(exc))
    log.info("alert.ingested", alert_id=alert.alert_id, service=alert.service, severity=alert.severity.value,
             fingerprint=fp, duplicate=not first, dedup_count=seen.count)
    return {"alert_id": alert.alert_id, "fingerprint": fp, "service": alert.service, "severity": alert.severity.value,
            "status": "deduplicated" if not first else "accepted", "dedup_of": dedup_of,
            "dedup_count": seen.count, "dedup_window_seconds": seen.window_expires_in}


async def _read_limited(request: Request, limit: int) -> bytes:
    """Read the body but stop at `limit` bytes, also when no Content-Length was sent (chunked)."""
    chunks, size = [], 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > limit:
            raise HTTPException(413, f"alert payload is larger than the limit of {limit} bytes")
        chunks.append(chunk)
    return b"".join(chunks)


@app.post("/v1/alerts/{source}", status_code=202)
async def receive(source: str, request: Request, x_iar_signature: str | None = Header(default=None)) -> dict[str, Any]:
    if source not in NORMALIZERS:
        raise HTTPException(404, f"unsupported source '{source}'. Supported: {sorted(NORMALIZERS)}")
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > settings.max_alert_body_bytes:
        raise HTTPException(413, f"alert payload is {declared} bytes; the limit is {settings.max_alert_body_bytes}")
    body = await _read_limited(request, settings.max_alert_body_bytes)
    _verify_signature(settings.webhook_secret, body, x_iar_signature)
    try:
        payload = json.loads(body)
        alerts = NORMALIZERS[source](payload)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(422, f"could not normalize {source} payload: {exc}") from exc
    if len(alerts) > settings.max_alerts_per_request:
        raise HTTPException(413, f"{len(alerts)} alerts in one request; the limit is {settings.max_alerts_per_request}")
    PAYLOAD_BYTES.labels(source).observe(len(body))
    results = [await ingest(a) for a in alerts]
    return {"received": len(results), "results": results}


@app.get("/v1/alerts/{alert_id}")
async def get_alert(alert_id: str) -> dict[str, Any]:
    row = await db.fetchrow("SELECT id, source, service, condition, fingerprint, severity, title, description, status, dedup_of, "
                            "incident_id, received_at, labels, annotations, context FROM alerts WHERE id=%s", alert_id)
    if not row:
        raise HTTPException(404, "alert not found")
    return row


@app.get("/v1/dedup/{fingerprint}")
async def dedup_window(fingerprint: str) -> dict[str, Any]:
    """The open dedup window for a fingerprint: first alert, how many repeats, when it closes."""
    info = await dedup.stats(fingerprint)
    if not info:
        raise HTTPException(404, "no open dedup window for this fingerprint")
    return info


@app.get("/v1/sources")
async def sources() -> dict[str, list[str]]:
    return {"sources": sorted(NORMALIZERS)}
