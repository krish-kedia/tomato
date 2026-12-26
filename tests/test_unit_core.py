"""Pure unit tests requiring no external Postgres or Redis services."""

import hashlib
import hmac
import time
from decimal import Decimal

import pytest

from app.core.errors import AppError
from app.core.security import create_access_token, decode_access_token, verify_webhook_signature
from app.db.session import normalize_database_url
from app.services.geo import compute_eta_seconds, haversine_km


def test_normalize_database_url_neon_ssl() -> None:
    raw = "postgres://user:pass@ep-cool-host.neon.tech/tomato?sslmode=require&channel_binding=require"
    url, connect_args = normalize_database_url(raw)
    assert url.startswith("postgresql+asyncpg://")
    assert "sslmode" not in url
    assert "channel_binding" not in url
    assert connect_args == {"ssl": "require"}


def test_jwt_roundtrip_and_invalid() -> None:
    token = create_access_token(actor_id="rider-1", role="rider", entity_id="rider-1")
    actor = decode_access_token(token)
    assert actor.id == "rider-1"
    assert actor.role == "rider"
    assert actor.entity_id == "rider-1"

    with pytest.raises(AppError) as exc_info:
        decode_access_token("not.a.valid.jwt")
    assert exc_info.value.code == "INVALID_TOKEN"


def test_webhook_hmac_verification_accepts_old_timestamps_and_rejects_bad_sig() -> None:
    secret = "whsec_aiopen_r2_test"
    raw_body = b'{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"ord_1","amount":299.0}}'
    old_ts = 1600000000  # Deliberately old timestamp to verify age is not rejected.
    sig = hmac.new(secret.encode(), f"{old_ts}.".encode() + raw_body, hashlib.sha256).hexdigest()

    assert verify_webhook_signature(raw_body, f"t={old_ts},v1={sig}", secret) == old_ts

    cur_ts = int(time.time())
    with pytest.raises(AppError) as bad:
        verify_webhook_signature(raw_body, f"t={cur_ts},v1={'0' * 64}", secret)
    assert bad.value.code == "INVALID_WEBHOOK_SIGNATURE"

    with pytest.raises(AppError) as missing:
        verify_webhook_signature(raw_body, None, secret)
    assert missing.value.code == "MISSING_WEBHOOK_SIGNATURE"


def test_eta_progression_and_haversine() -> None:
    dist = haversine_km(12.9716, 77.5946, 12.9816, 77.6046)
    assert 1.3 < dist < 1.8

    eta_ready = compute_eta_seconds(
        status="READY",
        pickup_lat=12.9716,
        pickup_lng=77.5946,
        delivery_lat=12.9916,
        delivery_lng=77.6146,
        rider_lat=12.9616,
        rider_lng=77.5846,
    )
    eta_picked_up_far = compute_eta_seconds(
        status="PICKED_UP",
        pickup_lat=12.9716,
        pickup_lng=77.5946,
        delivery_lat=12.9916,
        delivery_lng=77.6146,
        rider_lat=12.9716,
        rider_lng=77.5946,
    )
    eta_picked_up_near = compute_eta_seconds(
        status="PICKED_UP",
        pickup_lat=12.9716,
        pickup_lng=77.5946,
        delivery_lat=12.9916,
        delivery_lng=77.6146,
        rider_lat=12.9896,
        rider_lng=77.6126,
    )
    assert eta_ready is not None
    assert eta_picked_up_far is not None
    assert eta_picked_up_near is not None
    assert eta_picked_up_far > eta_picked_up_near
    assert (
        compute_eta_seconds(
            status="DELIVERED",
            pickup_lat=12.9716,
            pickup_lng=77.5946,
            delivery_lat=12.9916,
            delivery_lng=77.6146,
        )
        == 0
    )
    assert Decimal("40.00") * Decimal("1.20") == Decimal("48.0000")
