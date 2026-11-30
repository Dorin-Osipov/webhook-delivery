"""HMAC-SHA256 signing of the delivery ID, Unix timestamp and raw HTTP body."""
import base64
import hmac
import re
import time


def decode_secret(value):
    try:
        key = base64.b64decode(value, validate=True)
    except ValueError:
        raise ValueError("Expected a base64-encoded signing key") from None
    if len(key) < 32:
        raise ValueError("Signing keys must contain at least 32 random bytes")
    return key


def signature(key, event_id, timestamp, body):
    message = f"{event_id}.{timestamp}.".encode("ascii") + body
    digest = hmac.digest(key, message, "sha256")
    return "v1," + base64.b64encode(digest).decode("ascii")


def verified(key, headers, body, *, now=None):
    """Check one signature from our sender before parsing or processing the body."""
    event_id = headers.get("Webhook-Id", "")
    timestamp = headers.get("Webhook-Timestamp", "")
    supplied = headers.get("Webhook-Signature", "")
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", event_id):
        return False
    if not re.fullmatch(r"[0-9]{1,12}", timestamp) or not supplied.isascii():
        return False
    now = int(time.time()) if now is None else now
    if abs(now - int(timestamp)) > 300:
        return False
    return hmac.compare_digest(supplied, signature(key, event_id, timestamp, body))
