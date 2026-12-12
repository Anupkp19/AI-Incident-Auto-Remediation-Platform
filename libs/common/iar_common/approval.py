"""Human-approval tokens.

The approval surface (IAR Chat) mints a short-lived HMAC token when an on-call engineer
approves an action; the actuator refuses to execute any change without a valid token.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time


def mint_approval_token(secret: str, action_id: str, incident_id: str, approved_by: str, ttl: int = 900) -> str:
    body = {"a": action_id, "i": incident_id, "u": approved_by, "exp": int(time.time()) + ttl}
    raw = json.dumps(body, separators=(",", ":"), sort_keys=True).encode()
    sig = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    return base64.urlsafe_b64encode(raw).decode() + "." + sig


def verify_approval_token(secret: str, token: str, action_id: str, incident_id: str) -> str:
    """Returns the approver on success, raises ValueError otherwise."""
    try:
        b64, sig = token.split(".", 1)
        raw = base64.urlsafe_b64decode(b64.encode())
    except Exception as exc:  # noqa: BLE001
        raise ValueError("malformed approval token") from exc
    expected = hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, sig):
        raise ValueError("bad approval signature")
    body = json.loads(raw)
    if body["a"] != action_id or body["i"] != incident_id:
        raise ValueError("approval token is for a different action")
    if body["exp"] < time.time():
        raise ValueError("approval token expired")
    return body["u"]
