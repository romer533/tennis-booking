from __future__ import annotations

import logging

import httpx
import pytest
import respx

from tennis_booking.altegio import AltegioBusinessError, AltegioClient, AltegioTransportError
from tennis_booking.obs.logging import _BearerRedactFilter

from .test_cloudflare_challenge import BASE_URL, BOOK_PATH, SERVICE_ID, SLOT, STAFF_ID, _make_config


async def _book(client: AltegioClient) -> None:
    await client.create_booking(
        service_id=SERVICE_ID, staff_id=STAFF_ID, slot_dt_local=SLOT, fullname="R", phone="77000000000"
    )


@pytest.mark.parametrize(
    ("headers", "body", "expected"),
    [
        ({}, {"error_code": 1015, "retry_after": 10}, 10.0),
        ({"retry-after": "7"}, {}, 7.0),
        ({}, {"error_code": 1015}, None),
    ],
)
async def test_429_is_a_retryable_transport_error(
    headers: dict[str, str], body: dict[str, object], expected: float | None
) -> None:
    with respx.mock(base_url=BASE_URL) as mock:
        mock.post(BOOK_PATH).mock(return_value=httpx.Response(429, headers=headers, json=body))
        async with AltegioClient(_make_config()) as client:
            with pytest.raises(AltegioTransportError) as exc:
                await _book(client)
    assert exc.value.cause == "rate_limited"
    assert exc.value.retry_after_s == expected


async def test_no_team_members_text_means_not_open_yet() -> None:
    body = {"errors": {"code": 422, "message": "Currently, there are no team members available for booking"}}
    with respx.mock(base_url=BASE_URL) as mock:
        mock.post(BOOK_PATH).mock(return_value=httpx.Response(422, json=body))
        async with AltegioClient(_make_config()) as client:
            with pytest.raises(AltegioBusinessError) as exc:
                await _book(client)
    assert exc.value.code == "service_not_available"


def test_telegram_token_is_redacted_from_httpx_request_line() -> None:
    record = logging.LogRecord(
        "httpx",
        logging.INFO,
        __file__,
        1,
        'HTTP Request: %s %s "%s"',
        ("POST", httpx.URL("https://api.telegram.org/bot123456:SECRET-x_y/sendMessage"), "HTTP/1.1 200 OK"),
        None,
    )
    _BearerRedactFilter().filter(record)
    assert "SECRET" not in record.getMessage()
    assert "api.telegram.org/bot***/sendMessage" in record.getMessage()


async def test_no_booking_post_is_sent_while_banned() -> None:
    with respx.mock(base_url=BASE_URL) as mock:
        route = mock.post(BOOK_PATH).mock(return_value=httpx.Response(429, json={"retry_after": 600}))
        async with AltegioClient(_make_config()) as client:
            with pytest.raises(AltegioTransportError):
                await _book(client)
            with pytest.raises(AltegioTransportError) as exc:
                await _book(client)
    assert route.call_count == 1
    assert exc.value.cause == "rate_limited"
    assert exc.value.retry_after_s is not None and 590 < exc.value.retry_after_s <= 600
