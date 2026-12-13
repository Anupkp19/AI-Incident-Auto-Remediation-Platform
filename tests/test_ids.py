"""Incident (and alert/action/session) IDs are time-ordered UUIDv7s."""

from __future__ import annotations

import threading
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from iar_common.ids import is_uuid7, new_id, uuid7, uuid7_time
from iar_common.models import NormalizedAlert


def test_version_and_variant() -> None:
    u = uuid7()
    assert u.version == 7
    assert u.variant == uuid.RFC_4122
    assert is_uuid7(str(u))
    s = new_id()
    assert str(uuid.UUID(s)) == s  # canonical lower-case string form


def test_timestamp_is_encoded() -> None:
    before = datetime.now(UTC) - timedelta(milliseconds=1)
    created = uuid7_time(new_id())
    after = datetime.now(UTC) + timedelta(milliseconds=1)
    assert before <= created <= after


def test_ids_sort_in_creation_order_and_are_unique() -> None:
    ids = [new_id() for _ in range(20_000)]  # many land in the same millisecond
    assert len(set(ids)) == len(ids)
    assert ids == sorted(ids)
    assert [uuid.UUID(i) for i in ids] == sorted(uuid.UUID(i) for i in ids)


def test_unique_across_threads() -> None:
    out: list[str] = []
    lock = threading.Lock()

    def work() -> None:
        mine = [new_id() for _ in range(2_000)]
        with lock:
            out.extend(mine)

    threads = [threading.Thread(target=work) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(set(out)) == len(out) == 16_000


def test_rejects_other_versions() -> None:
    assert not is_uuid7(str(uuid.uuid4()))
    assert not is_uuid7("not-a-uuid")
    with pytest.raises(ValueError):
        uuid7_time(uuid.uuid4())


def test_alert_ids_default_to_uuid7() -> None:
    alert = NormalizedAlert(source="prometheus", service="checkout", condition="HighErrorRate", title="5xx spike")
    assert is_uuid7(alert.alert_id)
