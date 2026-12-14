"""Alert dedup in Redis on hash(env + service + condition): one incident per alert storm."""

from __future__ import annotations

import asyncio

from iar_common.dedup import AlertDeduplicator, dedup_key, meta_key, release
from iar_common.models import NormalizedAlert

from .fakes import ExpiringRedis


def fp(service: str = "checkout-api", condition: str = "http-5xx-rate", env: str = "prod") -> str:
    return NormalizedAlert(source="datadog", service=service, condition=condition, title="t", environment=env).fingerprint


def test_fingerprint_is_service_plus_condition_per_environment() -> None:
    a = NormalizedAlert(source="datadog", service="checkout-api", condition="http-5xx-rate", title="5xx from Datadog")
    b = NormalizedAlert(source="pagerduty", service="checkout-api", condition="http-5xx-rate", title="other wording",
                        severity="P1")
    assert a.fingerprint == b.fingerprint  # vendor, title and severity do not matter
    assert fp(condition="latency-p99") != fp()
    assert fp(service="payments-service") != fp()
    assert fp(env="staging") != fp()  # a staging storm never swallows a prod alert


async def test_storm_becomes_one_window_with_a_count() -> None:
    r = ExpiringRedis()
    d = AlertDeduplicator(r, ttl_seconds=900, max_window_seconds=3600)
    first = await d.check(fp(), "a1", now=r.now)
    assert not first.duplicate and first.count == 1 and first.dedup_of is None
    for i in range(2, 51):  # 49 repeats, e.g. every monitor re-firing during a cascade
        res = await d.check(fp(), f"a{i}", now=r.now)
        assert res.duplicate and res.dedup_of == "a1" and res.count == i
    info = await d.stats(fp())
    assert info["first_alert_id"] == "a1" and info["count"] == 50


async def test_window_slides_while_the_storm_keeps_firing() -> None:
    r = ExpiringRedis()
    d = AlertDeduplicator(r, ttl_seconds=900, max_window_seconds=3600)
    await d.check(fp(), "a1", now=r.now)
    for i in range(2, 5):  # a repeat every 10 minutes: a fixed 15-minute window would have expired by now
        r.now += 600
        res = await d.check(fp(), f"a{i}", now=r.now)
        assert res.duplicate and res.dedup_of == "a1"
        assert res.window_expires_in == 900


async def test_quiet_period_closes_the_window() -> None:
    r = ExpiringRedis()
    d = AlertDeduplicator(r, ttl_seconds=900, max_window_seconds=3600)
    await d.check(fp(), "a1", now=r.now)
    r.now += 901
    res = await d.check(fp(), "a2", now=r.now)
    assert not res.duplicate and res.count == 1


async def test_window_is_capped_so_a_permanent_condition_resurfaces() -> None:
    r = ExpiringRedis()
    d = AlertDeduplicator(r, ttl_seconds=900, max_window_seconds=3600)
    start = r.now
    await d.check(fp(), "a1", now=r.now)
    while r.now - start < 3600 - 600:
        r.now += 600
        assert (await d.check(fp(), "x", now=r.now)).duplicate
    r.now += 600  # past the cap: the slide was limited, so the window has closed
    res = await d.check(fp(), "fresh", now=r.now)
    assert not res.duplicate


async def test_concurrent_replicas_agree_on_one_first_alert() -> None:
    r = ExpiringRedis()
    d = AlertDeduplicator(r)
    results = await asyncio.gather(*(d.check(fp(), f"a{i}", now=r.now) for i in range(20)))
    assert sum(not x.duplicate for x in results) == 1
    assert len({x.dedup_of for x in results if x.duplicate}) == 1


async def test_release_on_resolve_lets_a_recurrence_open_a_new_incident() -> None:
    r = ExpiringRedis()
    d = AlertDeduplicator(r)
    await d.check(fp(), "a1", now=r.now)
    assert await release(r, [fp(), fp()]) == 2
    assert await r.get(dedup_key(fp())) is None and await r.hgetall(meta_key(fp())) == {}
    assert not (await d.check(fp(), "a2", now=r.now)).duplicate


async def test_different_services_in_a_cascade_keep_their_own_windows() -> None:
    r = ExpiringRedis()
    d = AlertDeduplicator(r)
    a = await d.check(fp("payments-service"), "p1", now=r.now)
    b = await d.check(fp("checkout-api"), "c1", now=r.now)
    assert not a.duplicate and not b.duplicate  # each service gets its own incident; the orchestrator correlates
