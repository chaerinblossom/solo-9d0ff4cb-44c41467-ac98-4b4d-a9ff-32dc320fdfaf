"""Full-range LSN behaviour: 0/0 .. FFFFFFFF/FFFFFFFF across the API.

Regression coverage for the bug where the legal value 80000000/0 was
rejected as out of range, plus the occupancy/reclaim math around 2**63.
"""

from __future__ import annotations

import sqlite3

import pytest
from fastapi.testclient import TestClient

from app import clock
from app.main import app
from tests.conftest import confirm, error_code, make_preview

BOUNDARY_2P63 = "80000000/0"  # 2**63: the value that used to be mis-rejected
MAX_LSN = "FFFFFFFF/FFFFFFFF"


@pytest.fixture()
def empty_client(tmp_path, monkeypatch):
    """Unseeded app so reclaim math is not entangled with the demo slots."""
    monkeypatch.setenv("DATABASE_PATH", str(tmp_path / "drill.db"))
    monkeypatch.setenv("SEED_DEMO", "false")
    monkeypatch.setenv("ENABLE_DEMO", "true")
    fake_now = [1_800_000_000]
    monkeypatch.setattr(clock, "now", lambda: fake_now[0])
    with TestClient(app) as test_client:
        yield test_client


def _create_slot(client, name, restart, confirmed, **overrides):
    payload = {
        "name": name,
        "slot_type": "logical",
        "restart_lsn": restart,
        "confirmed_flush_lsn": confirmed,
        "active": False,
        "disabled": True,
    }
    payload.update(overrides)
    response = client.post("/api/slots", json=payload)
    assert response.status_code == 201, response.text
    return response.json()


# ---------------------------------------------------------------------------
# Entry validation
# ---------------------------------------------------------------------------


def test_cluster_boundary_accepts_full_uint64_range(demo):
    for lsn in ("0/0", "7FFFFFFF/FFFFFFFF", BOUNDARY_2P63, "80000000/1", MAX_LSN):
        response = demo.put("/api/cluster", json={"wal_boundary_lsn": lsn})
        assert response.status_code == 200, lsn
        assert response.json()["wal_boundary_lsn"] == lsn.upper()
        assert demo.get("/api/cluster").json()["wal_boundary_lsn"] == lsn.upper()


def test_cluster_boundary_still_rejects_out_of_range(demo):
    for lsn in ("100000000/0", "0/100000000", "18446744073709551616", "-1/0", "junk"):
        response = demo.put("/api/cluster", json={"wal_boundary_lsn": lsn})
        assert response.status_code == 422, lsn
        assert error_code(response) == "validation_failed"


def test_slot_and_subscription_entry_beyond_signed_63(demo):
    demo.put("/api/cluster", json={"wal_boundary_lsn": MAX_LSN})
    slot = _create_slot(demo, "slot_far", BOUNDARY_2P63, MAX_LSN)
    assert slot["restart_lsn"] == BOUNDARY_2P63
    assert slot["confirmed_flush_lsn"] == MAX_LSN

    patched = demo.patch("/api/slots/slot_far", json={"restart_lsn": "80000000/1"})
    assert patched.status_code == 200
    assert patched.json()["restart_lsn"] == "80000000/1"

    sub = demo.post(
        "/api/subscriptions",
        json={"name": "sub_far", "slot_name": None, "status": "disabled", "confirmed_lsn": MAX_LSN},
    )
    assert sub.status_code == 201
    assert sub.json()["confirmed_lsn"] == MAX_LSN
    assert sub.json()["lag_bytes"] == 0

    again = demo.get("/api/subscriptions/sub_far").json()
    assert again["confirmed_lsn"] == MAX_LSN


# ---------------------------------------------------------------------------
# Occupancy / lag / reclaim math across 2**63
# ---------------------------------------------------------------------------


def test_occupancy_and_lag_across_the_boundary(demo):
    demo.put("/api/cluster", json={"wal_boundary_lsn": "80000000/00001000"})
    slot = _create_slot(demo, "slot_span", "7FFFFFFF/FFFFF000", "7FFFFFFF/FFFFF800")
    # 80000000/00001000 - 7FFFFFFF/FFFFF000 = 0x2000 bytes, spanning 2**63
    assert slot["occupancy"]["retained_bytes"] == 0x2000
    assert slot["occupancy"]["retention_lsn"] == "7FFFFFFF/FFFFF000"
    # subscriber lag: 80000000/00001000 - 7FFFFFFF/FFFFF800 = 0x1800
    assert slot["subscriber_lag"]["bytes"] == 0x1800
    assert slot["subscriber_lag"]["lagging"] is True

    demo.post(
        "/api/subscriptions",
        json={
            "name": "sub_span",
            "slot_name": None,
            "status": "disabled",
            "confirmed_lsn": "7FFFFFFF/FFFFFF00",
        },
    )
    sub = demo.get("/api/subscriptions/sub_span").json()
    assert sub["lag_bytes"] == 0x1100  # exact difference across 2**63


def test_reclaim_estimate_and_cleanup_across_the_boundary(empty_client):
    empty_client.put("/api/cluster", json={"wal_boundary_lsn": BOUNDARY_2P63})
    _create_slot(empty_client, "slot_floor", "7FFFFFFF/80000000", "7FFFFFFF/80000000")
    _create_slot(empty_client, "slot_next", "7FFFFFFF/C0000000", "7FFFFFFF/C0000000")

    inventory = empty_client.get("/api/inventory").json()
    # floor is below 2**63 while the boundary sits exactly on it
    assert inventory["summary"]["earliest_retained"]["lsn"] == "7FFFFFFF/80000000"
    assert inventory["summary"]["earliest_retained"]["retained_bytes"] == 0x80000000

    preview = make_preview(empty_client, ["slot_floor"])
    plan = preview["plan"]
    # next pin stays, so the reclaimable span is exactly 1 GiB
    assert plan["reclaimable_range"] == {
        "from_lsn": "7FFFFFFF/80000000",
        "to_lsn": "7FFFFFFF/C0000000",
        "bytes": 0x40000000,
        "human": "1.0 GiB",
    }
    assert plan["after_cleanup_earliest"]["lsn"] == "7FFFFFFF/C0000000"

    body = confirm(empty_client, preview).json()
    assert body["ok"] is True
    assert body["preview"]["result"]["reclaimed_estimate"]["bytes"] == 0x40000000

    after = empty_client.get("/api/inventory").json()
    assert after["summary"]["earliest_retained"]["lsn"] == "7FFFFFFF/C0000000"
    assert after["summary"]["total_retained_bytes"] == 0x40000000


def test_max_range_occupancy_formats_as_eib(demo):
    demo.put("/api/cluster", json={"wal_boundary_lsn": MAX_LSN})
    slot = _create_slot(demo, "slot_zero", "0/0", "0/0")
    assert slot["occupancy"]["retained_bytes"] == (1 << 64) - 1
    assert slot["occupancy"]["retained_human"] == "16.0 EiB"


# ---------------------------------------------------------------------------
# Drift reporting and persistence
# ---------------------------------------------------------------------------


def test_drift_diff_reports_exact_lsn_strings(demo):
    preview = make_preview(demo, ["slot_old_metrics"])
    demo.put("/api/cluster", json={"wal_boundary_lsn": BOUNDARY_2P63})
    response = confirm(demo, preview)
    assert response.status_code == 409
    detail = response.json()["error"]["detail"]
    change = detail["changes"][0]
    assert change["field"] == "wal_boundary_lsn"
    assert change["before"] == "0/2000000"
    assert change["after"] == BOUNDARY_2P63


def test_values_survive_restart_and_storage_is_biased(demo):
    demo.put("/api/cluster", json={"wal_boundary_lsn": BOUNDARY_2P63})
    _create_slot(demo, "slot_restart", "80000000/10", MAX_LSN)
    demo.post(
        "/api/subscriptions",
        json={"name": "sub_restart", "slot_name": None, "status": "disabled", "confirmed_lsn": MAX_LSN},
    )

    # the SQLite file really holds the biased int64 encoding
    raw = sqlite3.connect(str(demo.app.state.settings.database_path))
    try:
        stored_boundary = raw.execute("SELECT wal_boundary_lsn FROM cluster WHERE id = 1").fetchone()[0]
        stored_restart = raw.execute(
            "SELECT restart_lsn FROM slots WHERE name = 'slot_restart'"
        ).fetchone()[0]
        stored_confirmed = raw.execute(
            "SELECT confirmed_lsn FROM subscriptions WHERE name = 'sub_restart'"
        ).fetchone()[0]
    finally:
        raw.close()
    assert stored_boundary == 0  # 2**63 maps to int64 zero
    assert stored_restart == 0x10
    assert stored_confirmed == (1 << 63) - 1  # uint64 max maps to int64 max

    # a fresh app instance over the same file reads the identical values back
    with TestClient(app) as restarted:
        assert restarted.get("/api/cluster").json()["wal_boundary_lsn"] == BOUNDARY_2P63
        slot = restarted.get("/api/slots/slot_restart").json()
        assert slot["restart_lsn"] == "80000000/10"
        assert slot["confirmed_flush_lsn"] == MAX_LSN
        assert restarted.get("/api/subscriptions/sub_restart").json()["confirmed_lsn"] == MAX_LSN
