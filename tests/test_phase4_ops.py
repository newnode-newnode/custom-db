#!/usr/bin/env python3
"""Phase 4 Operations Verification: HTTP hardening (--bind, --read-only, --auth-token)
and Point-in-Time Recovery (scripts/wal_shipper.py --restore).
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT / "scripts"))

from customdb import CustomDB  # noqa: E402
import wal_shipper  # noqa: E402


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _http_req(url: str, method: str = "GET", body: dict | None = None, headers: dict | None = None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=3.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode("utf-8"))


def test_http_hardening() -> None:
    print("[Phase 4 Ops 1] HTTP server --bind, --auth-token, and --read-only...")
    port = _free_port()
    with tempfile.TemporaryDirectory(prefix="cdb_p4_http_") as tmp_dir:
        proc = subprocess.Popen(
            [
                str(ROOT / "db_engine"),
                "--port",
                str(port),
                "--bind",
                "127.0.0.1",
                "--read-only",
                "--auth-token",
                "secret123",
                "--data-dir",
                tmp_dir,
            ],
            cwd=str(ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            base = f"http://127.0.0.1:{port}"
            for _ in range(30):
                try:
                    code, _ = _http_req(f"{base}/catalog")
                    if code == 401:
                        break
                except Exception:
                    time.sleep(0.1)

            # 1. Missing token -> 401
            code, payload = _http_req(f"{base}/catalog")
            assert code == 401, f"Expected 401, got {code}"
            assert payload.get("ok") is False

            # 2. Wrong token -> 401
            code, _ = _http_req(
                f"{base}/query",
                method="POST",
                body={"sql": "SELECT 1;"},
                headers={"Authorization": "Bearer wrong"},
            )
            assert code == 401

            # 3. Valid Bearer token + read-only query -> 200
            code, payload = _http_req(
                f"{base}/query",
                method="POST",
                body={"sql": ".tables"},
                headers={"Authorization": "Bearer secret123"},
            )
            assert code == 200 and payload.get("ok") is True

            # 4. Valid X-API-Key + mutating SQL in --read-only mode -> 403
            code, payload = _http_req(
                f"{base}/query",
                method="POST",
                body={"sql": "INSERT INTO users VALUES (99, 'X', [1], 1);"},
                headers={"X-API-Key": "secret123"},
            )
            assert code == 403 and payload.get("ok") is False

            # 5. Mutating admin endpoints in --read-only mode -> 403
            for ep in ("/checkpoint", "/crash_recovery", "/reset"):
                code, payload = _http_req(
                    f"{base}{ep}",
                    method="POST",
                    headers={"Authorization": "Bearer secret123"},
                )
                assert code == 403, f"Expected 403 on {ep}, got {code}"
        finally:
            proc.terminate()
            proc.wait(timeout=5)
    print("  PASS")


def test_pitr_shipper_and_restore() -> None:
    print("[Phase 4 Ops 2] WAL shipper SHA-256 manifest & PITR --restore drill...")
    with tempfile.TemporaryDirectory(prefix="cdb_p4_pitr_") as root_tmp:
        root_p = Path(root_tmp)
        live_dir = root_p / "live"
        archive_dir = root_p / "archive"
        restore_mid_dir = root_p / "restore_mid"
        restore_latest_dir = root_p / "restore_latest"
        live_dir.mkdir()

        target = wal_shipper.LocalDryRunTarget(archive_dir)
        state_path = live_dir / ".wal_shipper_state.json"

        with CustomDB(str(live_dir)) as db:
            db.exec("CREATE TABLE orders (id INT PRIMARY KEY, tags MULTI STRING);")
            db.exec("INSERT INTO orders VALUES (1, ['core', 'eu']);")
            db.exec("INSERT INTO orders VALUES (2, ['core', 'us']);")
            db.exec("INSERT INTO orders VALUES (3, ['edge']);")
            db.exec(".checkpoint")
            wal_shipper.sync_once(live_dir, target, state_path)

            # Post-ckpt 1 mutations
            db.exec("INSERT INTO orders VALUES (4, ['mid', 'eu']);")
            db.exec("INSERT INTO orders VALUES (5, ['mid', 'us']);")
            wal_shipper.sync_once(live_dir, target, state_path)

            manifest_mid = wal_shipper.load_manifest(target)
            mid_lsn = max(s["max_lsn"] for s in manifest_mid["wal_segments"])

            # Later mutations + second checkpoint
            db.exec("INSERT INTO orders VALUES (6, ['late']);")
            db.exec("UPDATE orders SET tags APPEND 'vip' WHERE id = 1;")
            db.exec(".checkpoint")
            db.exec("INSERT INTO orders VALUES (7, ['tail']);")
            wal_shipper.sync_once(live_dir, target, state_path)

        # Verify manifest SHA-256 entries exist
        manifest = wal_shipper.load_manifest(target)
        assert len(manifest["checkpoints"]) == 2
        assert len(manifest["wal_segments"]) >= 2

        # Restore to mid_lsn
        info_mid = wal_shipper.restore_backup(target, restore_mid_dir, target_lsn=mid_lsn)
        assert info_mid["max_lsn"] <= mid_lsn

        with CustomDB(str(restore_mid_dir)) as rdb:
            rdb.exec(".recover")
            rdb.exec(".check")
            assert sorted(rdb.intersect_tags("orders", "tags", ["core"])) == [0, 1]
            assert sorted(rdb.intersect_tags("orders", "tags", ["mid"])) == [3, 4]
            assert rdb.intersect_tags("orders", "tags", ["late"]) == []
            assert rdb.intersect_tags("orders", "tags", ["vip"]) == []
            assert rdb.intersect_tags("orders", "tags", ["tail"]) == []

        # Restore to latest
        wal_shipper.restore_backup(target, restore_latest_dir)
        with CustomDB(str(restore_latest_dir)) as ldb:
            ldb.exec(".recover")
            ldb.exec(".check")
            assert sorted(ldb.intersect_tags("orders", "tags", ["vip"])) == [0]
            assert sorted(ldb.intersect_tags("orders", "tags", ["late"])) == [5]
            assert sorted(ldb.intersect_tags("orders", "tags", ["tail"])) == [6]

    print("  PASS")


if __name__ == "__main__":
    test_http_hardening()
    test_pitr_shipper_and_restore()
    print("All Phase 4 operational tests passed!")
