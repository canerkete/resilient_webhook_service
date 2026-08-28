"""HMAC verification for inbound webhooks.

Two properties matter and both are easy to get wrong:

1. Compare digests in constant time. `==` on strings short-circuits at the
   first differing byte, which leaks how much of a forged signature was right.
2. Sign the timestamp together with the body and reject old timestamps.
   Signing only the body means a captured request is replayable forever.
"""

from __future__ import annotations

import hashlib
import hmac
import time


class SignatureError(Exception):
    pass


def sign(secret: str, timestamp: str, body: bytes) -> str:
    message = timestamp.encode() + b"." + body
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


def verify(
    secret: str,
    timestamp: str | None,
    signature: str | None,
    body: bytes,
    tolerance_seconds: int = 300,
    now: float | None = None,
) -> None:
    """Raise SignatureError unless the request is authentic and fresh."""
    if not secret:
        return  # verification disabled; /health surfaces this

    if not timestamp or not signature:
        raise SignatureError("missing signature headers")

    try:
        sent_at = float(timestamp)
    except ValueError as exc:
        raise SignatureError("timestamp is not a number") from exc

    age = (time.time() if now is None else now) - sent_at
    if abs(age) > tolerance_seconds:
        raise SignatureError(f"timestamp outside tolerance ({age:.0f}s)")

    if not hmac.compare_digest(sign(secret, timestamp, body), signature):
        raise SignatureError("signature mismatch")
