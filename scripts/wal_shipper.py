#!/usr/bin/env python3
"""Incremental WAL & Checkpoint Cloud Shipper for Custom DB.

Watches `db.ckpt` and `db.wal` byte offsets and ships incremental WAL segments
plus checkpoint snapshots to any S3-compatible bucket (AWS S3 / Cloudflare R2
via `boto3`) or a local dry-run directory (`--dry-run-dir`) for PITR and
multi-agent state replication.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import signal
import sys
import time
from pathlib import Path
from typing import Optional

_RUNNING = True


def _handle_sig(signum, frame) -> None:
    global _RUNNING
    _RUNNING = False


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


class ShipperTarget:
    def upload_bytes(self, key: str, data: bytes) -> None:
        raise NotImplementedError


class LocalDryRunTarget(ShipperTarget):
    def __init__(self, out_dir: Path) -> None:
        self.out_dir = out_dir
        self.out_dir.mkdir(parents=True, exist_ok=True)

    def upload_bytes(self, key: str, data: bytes) -> None:
        dest = self.out_dir / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)


class S3Target(ShipperTarget):
    def __init__(self, bucket: str, prefix: str, endpoint_url: Optional[str]) -> None:
        try:
            import boto3  # type: ignore
        except ImportError as exc:
            raise RuntimeError(
                "boto3 is required for S3/R2 shipping (`pip install boto3`), "
                "or pass --dry-run-dir for local replication."
            ) from exc
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        kwargs = {"endpoint_url": endpoint_url} if endpoint_url else {}
        self.client = boto3.client("s3", **kwargs)

    def upload_bytes(self, key: str, data: bytes) -> None:
        full_key = f"{self.prefix}/{key}" if self.prefix else key
        self.client.put_object(Bucket=self.bucket, Key=full_key, Body=data)


def load_state(state_path: Path) -> dict:
    if state_path.exists():
        return json.loads(state_path.read_text(encoding="utf-8"))
    return {"wal_offset": 0, "wal_seq": 0, "ckpt_sha256": ""}


def save_state(state_path: Path, state: dict) -> None:
    tmp = state_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    tmp.replace(state_path)


def sync_once(data_dir: Path, target: ShipperTarget, state_path: Path) -> int:
    state = load_state(state_path)
    shipped = 0

    ckpt_path = data_dir / "db.ckpt"
    if ckpt_path.exists():
        digest = _sha256_file(ckpt_path)
        if digest != state.get("ckpt_sha256"):
            ts = int(time.time())
            key = f"checkpoints/db_{ts}_{digest[:12]}.ckpt"
            target.upload_bytes(key, ckpt_path.read_bytes())
            state["ckpt_sha256"] = digest
            shipped += 1
            print(f"[shipper] Shipped checkpoint -> {key}")

    wal_path = data_dir / "db.wal"
    if wal_path.exists():
        wal_size = wal_path.stat().st_size
        offset = int(state.get("wal_offset", 0))
        if wal_size < offset:
            # WAL was truncated/reset after a checkpoint
            offset = 0
        if wal_size > offset:
            with wal_path.open("rb") as f:
                f.seek(offset)
                delta = f.read(wal_size - offset)
            if delta:
                seq = int(state.get("wal_seq", 0)) + 1
                key = f"wal/seg_{seq:08d}_{offset}_{wal_size}.wal"
                target.upload_bytes(key, delta)
                state["wal_offset"] = wal_size
                state["wal_seq"] = seq
                shipped += 1
                print(
                    f"[shipper] Shipped WAL segment ({len(delta)} B) -> {key}"
                )

    save_state(state_path, state)
    return shipped


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Custom DB incremental WAL & checkpoint shipper"
    )
    parser.add_argument("--data-dir", default=".", help="Directory with db.wal & db.ckpt")
    parser.add_argument("--s3-bucket", default=None, help="S3 / R2 bucket name")
    parser.add_argument("--s3-prefix", default="customdb", help="S3 object key prefix")
    parser.add_argument("--endpoint-url", default=None, help="Custom S3/R2 endpoint URL")
    parser.add_argument("--dry-run-dir", default=None, help="Local directory target")
    parser.add_argument("--interval", type=float, default=2.0, help="Poll interval (s)")
    parser.add_argument("--once", action="store_true", help="Run one sync pass and exit")
    args = parser.parse_args()

    data_dir = Path(args.data_dir).resolve()
    state_path = data_dir / ".wal_shipper_state.json"

    if args.s3_bucket:
        target: ShipperTarget = S3Target(args.s3_bucket, args.s3_prefix, args.endpoint_url)
    else:
        dry_dir = Path(args.dry_run_dir or (data_dir / "wal_archive"))
        target = LocalDryRunTarget(dry_dir)

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    while _RUNNING:
        sync_once(data_dir, target, state_path)
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
