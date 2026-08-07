"""Shared, dependency-free network outage classification and recovery gating.

The gateway must stay alive when the host temporarily loses route, DNS, or
HTTPS connectivity.  This module centralizes the small amount of policy needed
by every profile: conservative transport-error classification, bounded jittered
backoff, and one outage/recovery transition per incident.
"""

from __future__ import annotations

import errno
import random
import socket
import ssl
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Callable, Optional


_TRANSIENT_CLASS_NAMES = frozenset(
    {
        "APIConnectionError",
        "APITimeoutError",
        "TimedOut",
        "NetworkError",
        "ReadError",
        "WriteError",
        "ConnectError",
        "ConnectTimeout",
        "ReadTimeout",
        "WriteTimeout",
        "PoolTimeout",
        "RemoteProtocolError",
        "ServerDisconnectedError",
        "ClientConnectorError",
        "ClientOSError",
        "gaierror",
    }
)

_TRANSIENT_ERRNOS = frozenset(
    value
    for value in (
        getattr(errno, "ECONNABORTED", None),
        getattr(errno, "ECONNREFUSED", None),
        getattr(errno, "ECONNRESET", None),
        getattr(errno, "EHOSTDOWN", None),
        getattr(errno, "EHOSTUNREACH", None),
        getattr(errno, "ENETDOWN", None),
        getattr(errno, "ENETRESET", None),
        getattr(errno, "ENETUNREACH", None),
        getattr(errno, "ETIMEDOUT", None),
    )
    if value is not None
)


def is_transient_network_error(exc: BaseException) -> bool:
    """Classify transport failures without misclassifying auth failures.

    The exception cause/context chain is bounded and cycle-safe.  Classification
    is deliberately based on concrete class names and network errnos rather
    than broad message matching, so provider 401/authentication failures remain
    fatal/actionable instead of entering the outage circuit.
    """

    seen: set[int] = set()
    current: Optional[BaseException] = exc
    for _ in range(12):
        if current is None or id(current) in seen:
            break
        seen.add(id(current))
        if type(current).__name__ in _TRANSIENT_CLASS_NAMES:
            return True
        if isinstance(current, OSError) and current.errno in _TRANSIENT_ERRNOS:
            return True
        current = current.__cause__ or current.__context__
    return False


def bounded_exponential_backoff(
    attempt: int,
    *,
    base_seconds: float = 5.0,
    cap_seconds: float = 300.0,
    jitter_ratio: float = 0.20,
    random_uniform: Callable[[float, float], float] = random.uniform,
) -> float:
    """Return a non-negative, hard-capped exponential delay with jitter."""

    exponent = max(0, int(attempt) - 1)
    nominal = min(float(cap_seconds), float(base_seconds) * (2**exponent))
    jitter = max(0.0, nominal * float(jitter_ratio))
    return max(0.0, min(float(cap_seconds), random_uniform(nominal - jitter, nominal + jitter)))


@dataclass(frozen=True)
class NetworkDecision:
    available: bool
    reason: Optional[str] = None
    incident: int = 0
    outage_notice: bool = False
    recovery_notice: bool = False
    next_probe_seconds: float = 0.0


def probe_route_dns_https(
    *,
    timeout_seconds: float = 2.0,
    route_target: tuple[str, int] = ("1.1.1.1", 443),
    dns_host: str = "api.telegram.org",
    https_url: str = "https://api.telegram.org/",
) -> tuple[bool, Optional[str]]:
    """Probe host-wide route, DNS, and HTTPS without third-party dependencies.

    Any HTTP response proves HTTPS transport, including 4xx responses from a
    deliberately unauthenticated endpoint.  Returned reasons contain only the
    failed stage and exception type, never URLs, response bodies, or secrets.
    """

    try:
        with socket.create_connection(route_target, timeout=timeout_seconds):
            pass
    except Exception as exc:
        return False, f"route:{type(exc).__name__}"

    try:
        socket.getaddrinfo(dns_host, 443, type=socket.SOCK_STREAM)
    except Exception as exc:
        return False, f"dns:{type(exc).__name__}"

    request = urllib.request.Request(https_url, method="HEAD", headers={"User-Agent": "Hermes-Network-Probe/1"})
    try:
        with urllib.request.urlopen(
            request,
            timeout=timeout_seconds,
            context=ssl.create_default_context(),
        ):
            pass
    except urllib.error.HTTPError:
        return True, None
    except Exception as exc:
        return False, f"https:{type(exc).__name__}"
    return True, None


class NetworkRecoveryGate:
    """Cache network health and emit one transition per outage incident."""

    def __init__(
        self,
        *,
        probe: Callable[[], tuple[bool, Optional[str]]] = probe_route_dns_https,
        healthy_probe_interval_seconds: float = 30.0,
        base_backoff_seconds: float = 5.0,
        cap_backoff_seconds: float = 60.0,
        jitter_ratio: float = 0.20,
        monotonic: Callable[[], float] = time.monotonic,
        random_uniform: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self._probe = probe
        self._healthy_interval = max(1.0, float(healthy_probe_interval_seconds))
        self._base_backoff = max(0.1, float(base_backoff_seconds))
        self._cap_backoff = max(self._base_backoff, float(cap_backoff_seconds))
        self._jitter_ratio = max(0.0, float(jitter_ratio))
        self._monotonic = monotonic
        self._random_uniform = random_uniform
        self._lock = threading.Lock()
        self._available = True
        self._reason: Optional[str] = None
        self._incident = 0
        self._attempt = 0
        self._next_probe_at = 0.0

    def check(self) -> NetworkDecision:
        with self._lock:
            now = self._monotonic()
            if now < self._next_probe_at:
                return NetworkDecision(
                    available=self._available,
                    reason=self._reason,
                    incident=self._incident,
                    next_probe_seconds=max(0.0, self._next_probe_at - now),
                )

            ok, reason = self._probe()
            if ok:
                recovered = not self._available
                self._available = True
                self._reason = None
                self._attempt = 0
                self._next_probe_at = now + self._healthy_interval
                return NetworkDecision(
                    available=True,
                    incident=self._incident,
                    recovery_notice=recovered,
                    next_probe_seconds=self._healthy_interval,
                )

            first_failure = self._available
            if first_failure:
                self._incident += 1
                self._attempt = 1
            else:
                self._attempt += 1
            self._available = False
            self._reason = reason or "network:unavailable"
            delay = bounded_exponential_backoff(
                self._attempt,
                base_seconds=self._base_backoff,
                cap_seconds=self._cap_backoff,
                jitter_ratio=self._jitter_ratio,
                random_uniform=self._random_uniform,
            )
            self._next_probe_at = now + delay
            return NetworkDecision(
                available=False,
                reason=self._reason,
                incident=self._incident,
                outage_notice=first_failure,
                next_probe_seconds=delay,
            )


_default_gate: Optional[NetworkRecoveryGate] = None
_default_gate_lock = threading.Lock()


def get_default_network_gate() -> NetworkRecoveryGate:
    """Return the process-wide gate shared by gateway and cron components."""

    global _default_gate
    if _default_gate is None:
        with _default_gate_lock:
            if _default_gate is None:
                _default_gate = NetworkRecoveryGate()
    return _default_gate
