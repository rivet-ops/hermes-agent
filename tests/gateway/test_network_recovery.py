"""Focused tests for shared transient-network recovery policy."""

from __future__ import annotations

import errno
import socket

from gateway.network_recovery import (
    NetworkRecoveryGate,
    bounded_exponential_backoff,
    is_transient_network_error,
)


class APIConnectionError(Exception):
    pass


class AuthenticationError(Exception):
    pass


def test_classifier_handles_provider_dns_and_wrapped_transport_errors():
    assert is_transient_network_error(APIConnectionError("offline"))
    assert is_transient_network_error(socket.gaierror("dns unavailable"))
    assert is_transient_network_error(OSError(errno.ENETUNREACH, "no route"))

    wrapper = RuntimeError("provider wrapper")
    wrapper.__cause__ = APIConnectionError("offline")
    assert is_transient_network_error(wrapper)


def test_classifier_does_not_treat_authentication_as_network_outage():
    assert not is_transient_network_error(AuthenticationError("401 invalid token"))
    assert not is_transient_network_error(PermissionError("403 forbidden"))


def test_backoff_is_jittered_but_hard_bounded():
    low = bounded_exponential_backoff(
        2,
        base_seconds=5,
        cap_seconds=60,
        jitter_ratio=0.2,
        random_uniform=lambda a, b: a,
    )
    high = bounded_exponential_backoff(
        2,
        base_seconds=5,
        cap_seconds=60,
        jitter_ratio=0.2,
        random_uniform=lambda a, b: b,
    )
    capped = bounded_exponential_backoff(
        99,
        base_seconds=5,
        cap_seconds=60,
        jitter_ratio=0.2,
        random_uniform=lambda a, b: b,
    )

    assert low == 8
    assert high == 12
    assert capped == 60


def test_gate_coalesces_one_outage_and_one_recovery_transition():
    now = [100.0]
    outcomes = iter(
        [
            (False, "dns:gaierror"),
            (False, "dns:gaierror"),
            (True, None),
        ]
    )
    gate = NetworkRecoveryGate(
        probe=lambda: next(outcomes),
        healthy_probe_interval_seconds=30,
        base_backoff_seconds=5,
        cap_backoff_seconds=60,
        jitter_ratio=0,
        monotonic=lambda: now[0],
    )

    first = gate.check()
    assert not first.available
    assert first.outage_notice
    assert not first.recovery_notice
    assert first.incident == 1

    cached = gate.check()
    assert not cached.available
    assert not cached.outage_notice
    assert not cached.recovery_notice

    now[0] += 5
    retry = gate.check()
    assert not retry.available
    assert not retry.outage_notice
    assert retry.incident == 1

    now[0] += 10
    recovered = gate.check()
    assert recovered.available
    assert recovered.recovery_notice
    assert not recovered.outage_notice
    assert recovered.incident == 1

    cached_healthy = gate.check()
    assert cached_healthy.available
    assert not cached_healthy.recovery_notice
