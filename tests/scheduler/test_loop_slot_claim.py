"""SchedulerLoop wiring: grace_polling reaches the engine, one claim per slot,
and no second poller while the regular poll is alive.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime

import pytest

from tennis_booking.common.tz import ALMATY
from tennis_booking.config.schema import GracePollingConfig, PollConfig
from tennis_booking.scheduler.loop import ScheduledAttempt
from tennis_booking.scheduler.window import next_open_window

from .conftest import FakeAltegioClient, FakeClock, FakeNTPChecker
from .test_loop_post_window_poll import (
    _booking,
    _build_loop,
    _config,
    _make_post_factory,
    _SpyLogger,
)

SLOT_LOCAL = datetime(2026, 5, 8, 18, 0, 0, tzinfo=ALMATY)


async def test_grace_and_shared_claim_reach_attempt_config(
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    ok_ntp_checker: FakeNTPChecker,
) -> None:
    grace = GracePollingConfig(period_s=900, interval_s=15)
    booking = _booking().model_copy(update={"grace_polling": grace})
    post_factory, _ = _make_post_factory()
    loop = _build_loop(
        _config(booking), make_clock(), fake_client([]), ntp_checker=ok_ntp_checker,
        attempt_factory=None, post_window_poll_factory=post_factory,
    )
    sa = ScheduledAttempt(booking, SLOT_LOCAL, next_open_window(SLOT_LOCAL))

    first = loop._build_attempt_config(sa)
    second = loop._build_attempt_config(sa)

    assert first.grace_polling == grace
    assert first.claim is not None and second.claim is not None
    assert first.claim.won is second.claim.won
    assert first.claim.lock is second.claim.lock


@pytest.mark.parametrize(("offset_days", "post_window_polls"), [(3, 0), (1, 1)])
async def test_post_window_poll_only_when_regular_poll_is_not_watching_yet(
    offset_days: int,
    post_window_polls: int,
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    ok_ntp_checker: FakeNTPChecker,
) -> None:
    booking = _booking(poll=PollConfig(interval_s=60, start_offset_days=offset_days))
    post_factory, post_created = _make_post_factory()
    window_open = next_open_window(SLOT_LOCAL)
    loop = _build_loop(
        _config(booking), make_clock(initial_utc=window_open), fake_client([]), ntp_checker=ok_ntp_checker,
        attempt_factory=None, post_window_poll_factory=post_factory,
    )
    sa = ScheduledAttempt(booking, SLOT_LOCAL, window_open)
    alive: asyncio.Task[None] = asyncio.create_task(asyncio.Event().wait())  # type: ignore[arg-type]
    key = (booking.name, SLOT_LOCAL.isoformat(), hash(booking.court_ids), booking.service_id, ":poll")
    loop._scheduled[key] = alive

    loop._maybe_spawn_post_window_poll(sa, _SpyLogger())
    await asyncio.sleep(0)

    assert len(post_created) == post_window_polls
    alive.cancel()
    await loop.stop()


async def test_provisional_claim_does_not_count_as_booked(
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    ok_ntp_checker: FakeNTPChecker,
) -> None:
    booking = _booking()
    post_factory, _ = _make_post_factory()
    loop = _build_loop(
        _config(booking), make_clock(), fake_client([]), ntp_checker=ok_ntp_checker,
        attempt_factory=None, post_window_poll_factory=post_factory,
    )
    key = (booking.name, SLOT_LOCAL, booking.court_ids, booking.service_id)
    loop._won_event_for(*key).set()

    async with loop._fire_lock_for(*key):
        assert not loop._slot_taken_care_of(*key)
    assert loop._slot_taken_care_of(*key)
