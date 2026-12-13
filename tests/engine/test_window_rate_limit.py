"""Regressions for 30.11 - 12.12: the window attempt got itself rate limited
(HTTP 429), treated that as a final loss, and grace polling was never wired.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta

from tennis_booking.altegio import (
    AltegioBusinessError,
    AltegioTransportError,
    BookableStaff,
    BookingResponse,
)
from tennis_booking.config.schema import GracePollingConfig
from tennis_booking.engine.attempt import AttemptConfig, BookingAttempt
from tennis_booking.engine.claim import SlotClaim
from tennis_booking.engine.poll import PollAttempt, PollConfigData
from tennis_booking.engine.poll_cache import PollResultCache

from .conftest import (
    SLOT,
    STAFF_ID,
    FakeAltegioClient,
    FakeClock,
    as_altegio_client,
    as_clock,
)
from .test_poll_attempt import FakePollClient, _make_attempt_config, _slot, as_client

GRACE = GracePollingConfig(period_s=120, interval_s=10)
BOOKED = BookingResponse(record_id=7, record_hash="h")


def _snv() -> AltegioBusinessError:
    return AltegioBusinessError(code="service_not_available", message="x", http_status=422)


def _limited(retry_after_s: float | None = None) -> AltegioTransportError:
    return AltegioTransportError("rate_limited", retry_after_s=retry_after_s)


def _claim() -> SlotClaim:
    return SlotClaim(won=asyncio.Event(), lock=asyncio.Lock())


def _bookable() -> list[BookableStaff]:
    return [BookableStaff(staff_id=STAFF_ID, is_bookable=True)]


async def test_window_spends_only_three_shots_per_slot(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    client = fake_client([])
    client.set_default_side_effect(_snv())
    cfg = attempt_config(parallel_shots=1)

    result = await BookingAttempt(cfg, as_altegio_client(client), as_clock(make_clock())).run(window_open)

    assert result.business_code == "service_not_available"
    assert len(client.create_booking_calls) == 3


async def test_grace_shoots_only_the_court_reported_free(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    free = STAFF_ID + 4
    busy = [BookableStaff(staff_id=STAFF_ID, is_bookable=False)]
    client = fake_client(
        [_snv(), _snv(), _snv(), BOOKED],
        staff_search_effects=[busy, [BookableStaff(staff_id=free, is_bookable=True)]],
    )
    cfg = attempt_config(
        court_ids=tuple(STAFF_ID + i for i in range(7)), max_parallel_shots=1, grace_polling=GRACE
    )
    clock = make_clock()

    result = await BookingAttempt(cfg, as_altegio_client(client), as_clock(clock)).run(window_open)

    assert result.status == "won"
    assert len(client.create_booking_calls) == 4
    assert client.create_booking_calls[-1]["staff_id"] == free
    assert 5.0 in clock.sleep_calls  # configured 10s is shortened


async def test_rate_limited_shot_is_retried_and_wins(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    clock = make_clock()
    client = fake_client([_limited(retry_after_s=3.0), BOOKED])
    cfg = attempt_config(parallel_shots=1)

    result = await BookingAttempt(cfg, as_altegio_client(client), as_clock(clock)).run(window_open)

    assert result.status == "won"
    assert 3.0 in clock.sleep_calls


async def test_rate_limit_outliving_the_fire_deadline_goes_to_grace(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    client = fake_client([_limited(retry_after_s=60.0), BOOKED], staff_search_effects=[_bookable()])
    cfg = attempt_config(parallel_shots=1, grace_polling=GRACE, claim=_claim())

    result = await BookingAttempt(cfg, as_altegio_client(client), as_clock(make_clock())).run(window_open)

    assert result.status == "won"
    assert len(client.search_staff_calls) == 1
    assert cfg.claim is not None and cfg.claim.won.is_set()


async def test_grace_fire_respects_the_shot_cap(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    client = fake_client([_limited(60.0), BOOKED], staff_search_effects=[_bookable()])
    cfg = attempt_config(
        court_ids=tuple(STAFF_ID + i for i in range(7)), max_parallel_shots=1, grace_polling=GRACE
    )

    result = await BookingAttempt(cfg, as_altegio_client(client), as_clock(make_clock())).run(window_open)

    assert result.status == "won"
    assert len(client.create_booking_calls) == 2  # one window shot, one grace shot


async def test_window_does_not_fire_when_a_sibling_already_booked(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    client = fake_client([])
    claim = _claim()
    claim.won.set()

    result = await BookingAttempt(
        attempt_config(claim=claim), as_altegio_client(client), as_clock(make_clock())
    ).run(window_open)

    assert result.business_code == "won_by_sibling"
    assert client.create_booking_calls == []


async def test_grace_stops_when_a_sibling_books(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    claim = _claim()

    async def sibling_wins() -> list[BookableStaff]:
        claim.won.set()
        return _bookable()

    client = fake_client([_limited(60.0)], staff_search_effects=[sibling_wins])
    cfg = attempt_config(parallel_shots=1, grace_polling=GRACE, claim=claim)

    result = await BookingAttempt(cfg, as_altegio_client(client), as_clock(make_clock())).run(window_open)

    assert result.business_code == "won_by_sibling"
    assert len(client.create_booking_calls) == 1


async def test_poll_does_not_refire_on_the_same_cached_answer() -> None:
    clock = FakeClock(initial_utc=(SLOT - timedelta(hours=1)).astimezone(), initial_mono=1000.0)
    bookable = [_slot(SLOT, is_bookable=True)]
    client = FakePollClient(
        search_effects=[bookable, [_slot(SLOT, is_bookable=True)]],
        booking_effects=[_snv(), BOOKED],
    )
    poll = PollAttempt(
        _make_attempt_config(),
        PollConfigData(interval_s=60, start_offset_days=2),
        as_client(client),
        clock,
        cache=PollResultCache(clock, ttl_s=120.0),
        pool_key="p",
    )

    result = await poll.run()

    assert result.status == "won"
    assert len(client.booking_calls) == 2
    assert len(client.search_calls) == 2  # second shot waited for fresh data


async def test_poll_keeps_hunting_after_a_rate_limited_shot() -> None:
    clock = FakeClock(initial_utc=(SLOT - timedelta(hours=1)).astimezone(), initial_mono=1000.0)
    client = FakePollClient(
        search_effects=[[_slot(SLOT, is_bookable=True)], [_slot(SLOT, is_bookable=True)]],
        booking_effects=[_limited(), BOOKED],
    )
    poll = PollAttempt(
        _make_attempt_config(), PollConfigData(interval_s=60, start_offset_days=2), as_client(client), clock
    )

    result = await poll.run()

    assert result.status == "won"


async def test_grace_stops_after_a_shot_with_a_lost_response(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    """A second shot could book the same hour twice — claim the slot and stop."""
    client = fake_client([_limited(60.0), AltegioTransportError("ReadTimeout")], staff_search_effects=[_bookable()])
    cfg = attempt_config(parallel_shots=1, grace_polling=GRACE, claim=_claim())

    result = await BookingAttempt(cfg, as_altegio_client(client), as_clock(make_clock())).run(window_open)

    assert result.transport_cause == "ReadTimeout"
    assert cfg.claim is not None and cfg.claim.won.is_set()
    assert len(client.create_booking_calls) == 2


async def test_grace_survives_a_poll_that_claims_and_misses(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    claim = _claim()

    class PollMidFire(FakeClock):
        """At the first grace tick a poll holds the claim; by the next it missed."""

        ticks = 0

        async def sleep(self, seconds: float) -> None:
            await super().sleep(seconds)
            if seconds != 5.0:
                return
            self.ticks += 1
            if self.ticks == 1:
                await claim.lock.acquire()
                claim.won.set()
            elif self.ticks == 2:
                claim.won.clear()
                claim.lock.release()

    client = fake_client([_limited(60.0), BOOKED], staff_search_effects=[_bookable()])
    cfg = attempt_config(parallel_shots=1, grace_polling=GRACE, claim=claim)
    clock = PollMidFire(initial_utc=make_clock().now_utc())

    result = await BookingAttempt(cfg, as_altegio_client(client), as_clock(clock)).run(window_open)

    assert result.status == "won"


async def test_lost_response_followed_by_429_does_not_enter_grace(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    client = fake_client([AltegioTransportError("ReadTimeout"), _limited(60.0)])
    cfg = attempt_config(parallel_shots=1, grace_polling=GRACE, claim=_claim())

    await BookingAttempt(cfg, as_altegio_client(client), as_clock(make_clock())).run(window_open)

    assert client.search_staff_calls == []
    assert len(client.create_booking_calls) == 2


async def test_grace_stops_hammering_a_court_that_keeps_refusing(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    client = fake_client([])
    client.set_default_side_effect(_snv())
    cfg = attempt_config(
        court_ids=tuple(STAFF_ID + i for i in range(7)),
        max_parallel_shots=1,
        grace_polling=GracePollingConfig(period_s=900, interval_s=10),
    )

    await BookingAttempt(cfg, as_altegio_client(client), as_clock(make_clock())).run(window_open)

    # 3 window shots + 5 quick grace shots + at most one a minute for 15 minutes.
    assert len(client.create_booking_calls) <= 3 + 5 + 15


async def test_lost_window_response_does_not_lead_to_grace(
    attempt_config: Callable[..., AttemptConfig],
    fake_client: Callable[..., FakeAltegioClient],
    make_clock: Callable[..., FakeClock],
    window_open: datetime,
) -> None:
    client = fake_client([AltegioTransportError("ReadTimeout")])
    client.set_default_side_effect(_snv())
    cfg = attempt_config(grace_polling=GRACE)

    await BookingAttempt(cfg, as_altegio_client(client), as_clock(make_clock())).run(window_open)

    assert client.search_staff_calls == []
