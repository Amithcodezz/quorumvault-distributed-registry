"""Security baseline: HMAC inter-node RPC signing, RBAC API-key auth, rate limiting,
and structured JSON logging without secret leakage.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import threading
import time
from collections import defaultdict, deque
from enum import IntEnum
from typing import Any, Deque, Dict, Optional

from fastapi import HTTPException, Request, status
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse

from .config import Settings


class Role(IntEnum):
    VIEWER = 1
    OPERATOR = 2
    ADMIN = 3


ROLE_NAMES: Dict[Role, str] = {
    Role.VIEWER: "viewer",
    Role.OPERATOR: "operator",
    Role.ADMIN: "admin",
}


class StructuredJsonFormatter(logging.Formatter):
    """Structured JSON formatter that avoids emitting sensitive credential headers."""

    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra = getattr(record, "extra_fields", None)
        if isinstance(extra, dict):
            for k, v in extra.items():
                if any(s in k.lower() for s in ("secret", "token", "password", "api_key")):
                    payload[k] = "***REDACTED***"
                else:
                    payload[k] = v
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_structured_logging(name: str = "quorumvault") -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(StructuredJsonFormatter())
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    return logger


def sign_internal_request(
    secret: str,
    sender_node_id: str,
    method: str,
    path: str,
    body_bytes: bytes,
    timestamp: Optional[int] = None,
) -> Dict[str, str]:
    """Create HMAC-SHA256 authentication headers for inter-node Raft RPCs."""
    ts = str(timestamp if timestamp is not None else int(time.time()))
    body_hash = hashlib.sha256(body_bytes).hexdigest()
    canonical = f"{sender_node_id}:{ts}:{method.upper()}:{path}:{body_hash}".encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return {
        "X-Raft-Node": sender_node_id,
        "X-Raft-Timestamp": ts,
        "X-Raft-Signature": sig,
    }


def verify_internal_request(
    secret: str,
    headers: Dict[str, str],
    method: str,
    path: str,
    body_bytes: bytes,
    max_skew_seconds: int = 60,
) -> str:
    """Verify HMAC-SHA256 headers on incoming inter-node RPCs; returns sender node_id."""
    norm = {k.lower(): v for k, v in headers.items()}
    sender = norm.get("x-raft-node", "")
    ts_raw = norm.get("x-raft-timestamp", "")
    sig = norm.get("x-raft-signature", "")

    if not sender or not ts_raw or not sig:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing inter-node Raft authentication headers.",
        )

    try:
        ts = int(ts_raw)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid Raft signature timestamp.",
        ) from exc

    if abs(int(time.time()) - ts) > max_skew_seconds:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Expired inter-node Raft RPC timestamp.",
        )

    body_hash = hashlib.sha256(body_bytes).hexdigest()
    canonical = f"{sender}:{ts_raw}:{method.upper()}:{path}:{body_hash}".encode("utf-8")
    expected = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()

    if not hmac.compare_digest(sig, expected):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid inter-node Raft HMAC signature.",
        )
    return sender


def resolve_client_role(request: Request, settings: Settings) -> Optional[Role]:
    """Extract and validate client API key from X-API-Key or Bearer Authorization header."""
    api_key = request.headers.get("x-api-key")
    if not api_key:
        auth_header = request.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            api_key = auth_header[7:].strip()

    if not api_key:
        return None

    if settings.admin_api_key and hmac.compare_digest(api_key, settings.admin_api_key):
        return Role.ADMIN
    if settings.operator_api_key and hmac.compare_digest(api_key, settings.operator_api_key):
        return Role.OPERATOR
    if settings.viewer_api_key and hmac.compare_digest(api_key, settings.viewer_api_key):
        return Role.VIEWER
    return None


def require_role(required: Role, settings: Settings, request: Request) -> Role:
    """Enforce RBAC policy; raises 401 if unauthenticated or 403 if insufficient role."""
    if not settings.auth_enabled:
        return Role.ADMIN

    role = resolve_client_role(request, settings)
    if role is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required. Provide a valid X-API-Key or Bearer token.",
        )
    if role < required:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                f"Insufficient permissions: '{ROLE_NAMES[role]}' role cannot perform "
                f"'{ROLE_NAMES[required]}' operation."
            ),
        )
    return role


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Per-client-IP sliding-window rate limiter protecting API endpoints."""

    def __init__(self, app, rpm_limit: int = 600, exempt_prefixes: tuple[str, ...] = ("/internal/", "/api/health")) -> None:
        super().__init__(app)
        self.rpm_limit = rpm_limit
        self.exempt_prefixes = exempt_prefixes
        self._lock = threading.Lock()
        self._buckets: Dict[str, Deque[float]] = defaultdict(deque)

    async def dispatch(self, request: Request, call_next):
        if self.rpm_limit <= 0 or request.url.path.startswith(self.exempt_prefixes):
            return await call_next(request)

        client_ip = request.client.host if request.client else "unknown"
        now = time.monotonic()
        cutoff = now - 60.0

        with self._lock:
            q = self._buckets[client_ip]
            while q and q[0] < cutoff:
                q.popleft()
            if len(q) >= self.rpm_limit:
                retry_after = max(1, int(60 - (now - q[0])))
                return JSONResponse(
                    status_code=429,
                    headers={"Retry-After": str(retry_after)},
                    content={"detail": "Rate limit exceeded. Slow down requests.", "status_code": 429},
                )
            q.append(now)

        return await call_next(request)
