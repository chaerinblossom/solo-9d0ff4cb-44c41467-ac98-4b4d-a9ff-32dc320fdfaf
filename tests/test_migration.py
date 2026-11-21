"""Upgrade tests: a v1 SQLite database (raw LSN storage, CHECK (lsn >= 0))
must migrate to v2 automatically, keep inventory/history queryable, and keep
pre-upgrade previews confirmable with their original fingerprint.
"""

from __future__ import annotations

import json
import sqlite3

import pytest

from app import db, services
from app.analysis import (
    build_cleanup_plan,
    build_inventory_view,
    fingerprint_snapshot,
    load_snapshot,
)
from app.config import Settings
from app.errors import Conflict

# The v1 schema exactly as shipped before the uint64 fix (git HEAD).
V1_SCHEMA = """
CREATE TABLE cluster (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    wal_boundary_lsn INTEGER NOT NULL CHECK (wal_boundary_lsn >= 0),
    revision INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
    updated_at INTEGER NOT NULL
);
CREATE TABLE slots (
    name TEXT PRIMARY KEY,
    slot_type TEXT NOT NULL CHECK (slot_type IN ('logical', 'physical')),
    restart_lsn INTEGER NOT NULL CHECK (restart_lsn >= 0),
    confirmed_flush_lsn INTEGER CHECK (confirmed_flush_lsn >= 0),
    active INTEGER NOT NULL CHECK (active IN (0, 1)),
    disabled INTEGER NOT NULL CHECK (disabled IN (0, 1)),
    wal_status TEXT NOT NULL CHECK (wal_status IN ('reserved', 'extended', 'unreserved', 'lost')),
    plugin TEXT,
    note TEXT,
    updated_at INTEGER NOT NULL,
    CHECK (NOT (active = 1 AND disabled = 1)),
    CHECK (slot_type = 'physical' OR confirmed_flush_lsn IS NOT NULL)
);
CREATE TABLE subscriptions (
    name TEXT PRIMARY KEY,
    slot_name TEXT REFERENCES slots(name) ON DELETE RESTRICT,
    status TEXT NOT NULL CHECK (status IN ('online', 'stalled', 'disabled')),
    confirmed_lsn INTEGER NOT NULL CHECK (confirmed_lsn >= 0),
    note TEXT,
    updated_at INTEGER NOT NULL,
    CHECK (status = 'disabled' OR slot_name IS NOT NULL)
);
CREATE TABLE previews (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    revision_at_preview INTEGER NOT NULL,
    fingerprint TEXT NOT NULL,
    request_json TEXT NOT NULL,
    snapshot_json TEXT NOT NULL,
    plan_json TEXT NOT NULL,
    result_json TEXT,
    reject_reason TEXT,
    reject_detail_json TEXT,
    note TEXT
);
CREATE TABLE demo_state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    preview_id TEXT,
    detail_json TEXT NOT NULL
);
"""

V1_SLOTS = [
    # name, slot_type, restart_lsn, confirmed_flush_lsn, active, disabled, wal_status, plugin, note
    ("slot_old", "logical", 0x1000000, 0x1F00000, 0, 1, "reserved", "pgoutput", "升级前录入"),
    ("slot_pin", "logical", 0x1800000, 0x1F00000, 0, 1, "reserved", None, None),
]
V1_SUBS = [
    # name, slot_name, status, confirmed_lsn, note
    ("sub_old", "slot_old", "disabled", 0x1F00000, "升级前已停用"),
]

FAR_FUTURE = 4_000_000_000  # 2096: the legacy previews have not expired


def _v1_snapshot() -> dict:
    """What v1 ``load_snapshot`` returned for the fixture data."""
    return {
        "wal_boundary_lsn": 0x2000000,
        "revision": 3,
        "updated_at": 111,
        "slots": [
            {
                "name": name,
                "slot_type": slot_type,
                "restart_lsn": restart,
                "confirmed_flush_lsn": confirmed,
                "active": active,
                "disabled": disabled,
                "wal_status": wal_status,
                "plugin": plugin,
                "note": note,
                "updated_at": 111,
            }
            for name, slot_type, restart, confirmed, active, disabled, wal_status, plugin, note in V1_SLOTS
        ],
        "subscriptions": [
            {
                "name": name,
                "slot_name": slot_name,
                "status": status,
                "confirmed_lsn": confirmed,
                "note": note,
                "updated_at": 111,
            }
            for name, slot_name, status, confirmed, note in V1_SUBS
        ],
    }


def _insert_preview(conn: sqlite3.Connection, preview_id: str, snapshot: dict, slot_names: list[str]) -> str:
    """Store a preview row exactly as the pre-upgrade service would have.

    The fingerprint/plan algorithms are unchanged by the storage fix, so
    building them with the current code yields byte-identical artifacts.
    """
    fingerprint = fingerprint_snapshot(snapshot)
    plan = build_cleanup_plan(snapshot, slot_names)
    conn.execute(
        """
        INSERT INTO previews
            (id, status, created_at, expires_at, revision_at_preview, fingerprint,
             request_json, snapshot_json, plan_json, note)
        VALUES (?, 'preview', 100, ?, ?, ?, ?, ?, ?, '升级前生成')
        """,
        (
            preview_id,
            FAR_FUTURE,
            snapshot["revision"],
            fingerprint,
            json.dumps({"slot_names": slot_names, "note": None}, ensure_ascii=False),
            json.dumps(snapshot, ensure_ascii=False),
            json.dumps(plan, ensure_ascii=False),
        ),
    )
    return fingerprint


def _build_v1_database(path) -> dict[str, str]:
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript(V1_SCHEMA)
    snapshot = _v1_snapshot()
    conn.execute(
        "INSERT INTO cluster (id, wal_boundary_lsn, revision, updated_at) VALUES (1, ?, ?, ?)",
        (snapshot["wal_boundary_lsn"], snapshot["revision"], snapshot["updated_at"]),
    )
    for slot in V1_SLOTS:
        conn.execute(
            """
            INSERT INTO slots (name, slot_type, restart_lsn, confirmed_flush_lsn, active,
                               disabled, wal_status, plugin, note, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 111)
            """,
            slot,
        )
    for sub in V1_SUBS:
        conn.execute(
            "INSERT INTO subscriptions (name, slot_name, status, confirmed_lsn, note, updated_at) "
            "VALUES (?, ?, ?, ?, ?, 111)",
            sub,
        )
    fingerprints = {
        "legacy-ok": _insert_preview(conn, "legacy-ok", snapshot, ["slot_old"]),
        "legacy-drift": _insert_preview(conn, "legacy-drift", snapshot, ["slot_pin"]),
    }
    conn.execute(
        "INSERT INTO events (at, event_type, preview_id, detail_json) VALUES (100, 'cleanup_completed', NULL, ?)",
        (json.dumps({"deleted_slots": ["slot_history"]}),),
    )
    conn.commit()
    conn.close()
    return fingerprints


@pytest.fixture()
def v1_env(tmp_path):
    path = tmp_path / "legacy.db"
    fingerprints = _build_v1_database(path)
    settings = Settings(
        database_path=path,
        preview_ttl_seconds=900,
        seed_demo=False,
        demo_enabled=True,
        busy_timeout_ms=1000,
    )
    return settings, fingerprints


def _open(settings) -> sqlite3.Connection:
    conn = db.connect(settings)
    db.initialize(conn)
    return conn


def test_v1_database_migrates_in_place_and_stays_queryable(v1_env):
    settings, fingerprints = v1_env
    conn = _open(settings)
    try:
        assert int(conn.execute("PRAGMA user_version").fetchone()[0]) == db.SCHEMA_VERSION
        # storage really was re-encoded (biased into signed int64)
        stored = conn.execute("SELECT wal_boundary_lsn FROM cluster WHERE id = 1").fetchone()[0]
        assert stored == 0x2000000 - (1 << 63)
        # no leftover v1 tables
        names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {"cluster_v1", "slots_v1", "subscriptions_v1"} & names

        # inventory reads back with the original logical values
        snapshot = load_snapshot(conn)
        assert snapshot["wal_boundary_lsn"] == 0x2000000
        assert snapshot["revision"] == 3
        by_name = {s["name"]: s for s in snapshot["slots"]}
        assert by_name["slot_old"]["restart_lsn"] == 0x1000000
        view = build_inventory_view(snapshot)
        assert view["wal_boundary_lsn"] == "0/2000000"
        assert view["slots"][0]["occupancy"]["retained_bytes"] == 0x2000000 - 0x1000000

        # cleanup history and pending previews survive the upgrade
        previews = services.list_previews(conn)
        assert {p["id"] for p in previews} == {"legacy-ok", "legacy-drift"}
        assert all(p["status"] == "preview" for p in previews)
        assert previews[0]["fingerprint"] in set(fingerprints.values())
        event_types = [r["event_type"] for r in conn.execute("SELECT event_type FROM events")]
        assert "cleanup_completed" in event_types  # pre-upgrade history
        assert "schema_migrated" in event_types
    finally:
        conn.close()

    # reopening must not re-migrate (no double bias)
    conn = _open(settings)
    try:
        again = load_snapshot(conn)
        assert again["wal_boundary_lsn"] == 0x2000000
        assert fingerprint_snapshot(again) == fingerprints["legacy-ok"]
    finally:
        conn.close()


def test_pre_upgrade_preview_confirms_with_original_fingerprint(v1_env):
    settings, fingerprints = v1_env
    conn = _open(settings)
    try:
        doc = services.confirm_with_faults(conn, "legacy-ok", fingerprints["legacy-ok"])
        assert doc["ok"] is True
        preview = doc["preview"]
        assert preview["status"] == "completed"
        assert preview["result"]["deleted_slots"] == ["slot_old"]
        assert preview["result"]["detached_subscriptions"] == ["sub_old"]
        assert preview["result"]["reclaimed_estimate"]["from_lsn"] == "0/1000000"

        snapshot = load_snapshot(conn)
        assert "slot_old" not in {s["name"] for s in snapshot["slots"]}
        sub = {s["name"]: s for s in snapshot["subscriptions"]}["sub_old"]
        assert sub["slot_name"] is None
    finally:
        conn.close()


def test_pre_upgrade_preview_rejects_whole_batch_on_drift(v1_env):
    settings, fingerprints = v1_env
    conn = _open(settings)
    try:
        services.update_cluster_boundary(conn, "0/2100000")
        with pytest.raises(Conflict) as excinfo:
            services.confirm_with_faults(conn, "legacy-drift", fingerprints["legacy-drift"])
        exc = excinfo.value
        assert exc.code == "preview_stale"
        change = exc.detail["changes"][0]
        assert change["field"] == "wal_boundary_lsn"
        assert change["before"] == "0/2000000"
        assert change["after"] == "0/2100000"

        # nothing deleted; the refusal is recorded on the preview
        snapshot = load_snapshot(conn)
        assert "slot_pin" in {s["name"] for s in snapshot["slots"]}
        stored = services.get_preview(conn, "legacy-drift")
        assert stored["status"] == "rejected"
    finally:
        conn.close()


def test_fresh_database_is_created_as_v2(tmp_path):
    settings = Settings(
        database_path=tmp_path / "fresh.db",
        preview_ttl_seconds=900,
        seed_demo=True,
        demo_enabled=True,
        busy_timeout_ms=1000,
    )
    conn = db.connect(settings)
    try:
        db.initialize(conn)
        assert int(conn.execute("PRAGMA user_version").fetchone()[0]) == db.SCHEMA_VERSION
        ddl = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='cluster'"
        ).fetchone()[0]
        assert ">= 0" not in ddl
        db.seed(conn, reset=True)
        assert load_snapshot(conn)["wal_boundary_lsn"] == db.WAL_BOUNDARY
    finally:
        conn.close()
