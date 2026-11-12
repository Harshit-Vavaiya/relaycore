import hmac
import hashlib
import time
from typing import Dict, Tuple

def compute_hmac_sha256(secret: str, data: str) -> str:
    """Compute hex-encoded HMAC-SHA256 signature."""
    mac = hmac.new(
        key=secret.encode("utf-8"),
        msg=data.encode("utf-8"),
        digestmod=hashlib.sha256
    )
    return mac.hexdigest()

def generate_security_headers(
    payload_str: str,
    secret: str,
    idempotency_key: str,
    attempt_count: int
) -> Dict[str, str]:
    """Generate cryptographic signature headers for outbound dispatch."""
    timestamp = int(time.time())
    signature_data = f"{timestamp}.{payload_str}"
    signature = compute_hmac_sha256(secret, signature_data)

    return {
        "X-Signature-256": signature,
        "X-Timestamp": str(timestamp),
        "X-Idempotency-Key": idempotency_key,
        "X-Attempt-Count": str(attempt_count),
        "Content-Type": "application/json"
    }

def verify_signature(
    payload_bytes: bytes,
    secret: str,
    signature: str,
    timestamp_header: str,
    tolerance_seconds: int = 300
) -> Tuple[bool, str]:
    """
    Verify incoming HMAC signature and timestamp freshness.
    Returns (is_valid, reason).
    """
    if not signature or not timestamp_header:
        return False, "Missing X-Signature-256 or X-Timestamp headers"

    try:
        timestamp = int(timestamp_header)
    except ValueError:
        return False, "Invalid timestamp format"

    now = int(time.time())
    if abs(now - timestamp) > tolerance_seconds:
        return False, f"Timestamp expired or out of tolerance window (drift: {abs(now - timestamp)}s > {tolerance_seconds}s)"

    payload_str = payload_bytes.decode("utf-8")
    expected_data = f"{timestamp}.{payload_str}"
    expected_signature = compute_hmac_sha256(secret, expected_data)

    # Constant-time comparison to prevent timing attacks
    if not hmac.compare_digest(expected_signature, signature):
        return False, "Signature mismatch"

    return True, "Signature verified successfully"
