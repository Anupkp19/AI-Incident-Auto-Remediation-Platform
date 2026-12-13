"""Time-ordered unique IDs (UUID version 7, RFC 9562).

Every incident, alert, proposed action and chat session gets a UUIDv7:

     0                   1                   2                   3
     0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    |                    unix_ts_ms (48 bits)                       |
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    |       unix_ts_ms              |  ver=7|   counter (12 bits)   |
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    |var|                   random (62 bits)                        |
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
    |                       random                                  |
    +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+

Why v7 and not v4:
* the creation time is encoded in the ID, so it can be read back without a lookup
  (`uuid7_time`) and IDs sort in creation order as strings, bytes and Postgres `uuid`;
* new rows land at the end of the primary-key B-tree instead of random pages, which
  keeps inserts and index size healthy as the incident history grows;
* uniqueness: 62 random bits per ID, plus a 12-bit counter (RFC 9562 section 6.2,
  method 1) that makes IDs from one process strictly increasing, even when many are
  minted in the same millisecond or the wall clock steps backwards.

The Python standard library only gained `uuid.uuid7()` in 3.14; this module works on
3.11+ and returns plain `uuid.UUID` objects, so Postgres, Pydantic and JSON accept them
like any other UUID.
"""

from __future__ import annotations

import secrets
import threading
import time
import uuid
from datetime import UTC, datetime

_MAX_COUNTER = 0xFFF
_lock = threading.Lock()
_last_ms = 0
_counter = 0


def _next_timestamp_and_counter() -> tuple[int, int]:
    global _last_ms, _counter
    now_ms = time.time_ns() // 1_000_000
    with _lock:
        if now_ms > _last_ms:
            _last_ms = now_ms
            # start the counter at a random point in its lower half, leaving room to count up
            _counter = secrets.randbits(11)
        else:
            # same millisecond (or the clock went back): keep the order by counting up
            _counter += 1
            if _counter > _MAX_COUNTER:
                _last_ms += 1
                _counter = secrets.randbits(11)
        return _last_ms, _counter


def uuid7() -> uuid.UUID:
    """A new UUIDv7: 48-bit Unix time in ms, version 7, 12-bit counter, 62 random bits."""
    unix_ms, counter = _next_timestamp_and_counter()
    value = (unix_ms & 0xFFFF_FFFF_FFFF) << 80
    value |= 0x7 << 76
    value |= counter << 64
    value |= 0b10 << 62
    value |= secrets.randbits(62)
    return uuid.UUID(int=value)


def new_id() -> str:
    """The canonical string form of a fresh UUIDv7, as stored and sent between services."""
    return str(uuid7())


def is_uuid7(value: str | uuid.UUID) -> bool:
    try:
        u = value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))
    except ValueError:
        return False
    return u.version == 7 and u.variant == uuid.RFC_4122


def uuid7_time(value: str | uuid.UUID) -> datetime:
    """When a UUIDv7 was created (UTC, millisecond precision). Raises ValueError otherwise."""
    u = value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))
    if not is_uuid7(u):
        raise ValueError(f"not a UUIDv7: {value}")
    return datetime.fromtimestamp((u.int >> 80) / 1000, tz=UTC)
