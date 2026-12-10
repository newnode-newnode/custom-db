#!/usr/bin/env python3
"""Incremental WAL & Checkpoint Cloud Shipper + PITR Restore for Custom DB.

Watches `db.ckpt` and `db.wal` frame offsets, ships incremental WAL segments
and checkpoint snapshots with SHA-256 manifests to an S3-compatible bucket
(AWS S3 / Cloudflare R2 via `boto3`) or a local directory (`--dry-run-dir`),
and supports verified Point-in-Time / Target-LSN recovery (`--restore`).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import signal
import struct
import sys
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple

_RUNNING = True

CKPT_MAGIC = b"CDBC"
CKPT_HEADER_FMT = "<4sIQ"  # magic[4], version(u32), ckpt_lsn(u64)
CKPT_HEADER_SIZE = struct.calcsize(CKPT_HEADER_FMT)  # 16

WAL_MAGIC = 0x57424443  # "CDBW" little-endian
WAL_HEADER_FMT = "<IIQIIB7xQ"  # magic, ver, lsn, crc32, payload_len, op_type, pad[7], tx_id
WAL_HEADER_SIZE = struct.calcsize(WAL_HEADER_FMT)  # 40


def _handle_sig(signum, frame) -> None:
    global _RUNNING
    _RUNNING = False


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _parse_ckpt_lsn(data: bytes) -> Optional[int]:
    if len(data) < CKPT_HEADER_SIZE:
        return None
    magic, _ver, ckpt_lsn = struct.unpack_from(CKPT_HEADER_FMT, data, 0)
    if magic != CKPT_MAGIC:
        return None
    return int(ckpt_lsn)


def _scan_wal_frames(data: bytes) -> Tuple[List[Tuple[int, int, bytes]], int]:
    """Scan complete WAL frames from raw bytes.

    Returns (frames, consumed_bytes) where each frame is (lsn, op_type, raw_frame_bytes).
    """
    frames: List[Tuple[int, int, bytes]] = []
    pos = 0
    n = len(data)
    while pos + WAL_HEADER_SIZE <= n:
        magic, _ver, lsn, _crc32, pay_len, op_type, _tx_id = struct.unpack_from(
            WAL_HEADER_FMT, data, pos
        )
        if magic != WAL_MAGIC or pay_len > 64 * 1024 * 1024:
            break
        frame_end = pos + WAL_HEADER_SIZE + pay_len
        if frame_end > n:
            break
        frames.append((int(lsn), int(op_type), data[pos:frame_end]))
        pos = frame_end
    return frames, pos


class ShipperTarget:
    def upload_bytes(self, key: str, data: bytes) -> None:
        raise NotImplementedError

    def download_bytes(self, key: str) -> bytes:
        raise NotImplementedError

    def exists(self, key: str) -> bool:
        raise NotImplementedError


class LocalDryRunTarget(ShipperTarget):
    def __init__(self, out_dir: Path) -> None:
        self.out_dir = out_dir
        self.out_dir.mkdir(parents=True, exist_ok=True)

    def upload_bytes(self, key: str, data: bytes) -> None:
        dest = self.out_dir / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".tmp")
        with tmp.open("wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, dest)

    def download_bytes(self, key: str) -> bytes:
        return (self.out_dir / key).read_bytes()

    def exists(self, key: str) -> bool:
        return (self.out_dir / key).exists()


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

    def _full_key(self, key: str) -> str:
        return f"{self.prefix}/{key}" if self.prefix else key

    def upload_bytes(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=self._full_key(key), Body=data)

    def download_bytes(self, key: str) -> bytes:
        resp = self.client.get_object(Bucket=self.bucket, Key=self._full_key(key))
        return resp["Body"].read()

    def exists(self, key: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=self._full_key(key))
            return True
        except Exception:
            return False


def _with_retries(fn, max_attempts: int = 4, base_delay: float = 0.05):
    last_exc: Optional[Exception] = None
    for attempt in range(max_attempts):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if attempt + 1 < max_attempts:
                time.sleep(base_delay * (2 ** attempt))
    assert last_exc is not None
    raise last_exc


def load_state(state_path: Path) -> dict:
    if state_path.exists():
        return json.loads(state_path.read_text(encoding="utf-8"))
    return {"wal_offset": 0, "wal_seq": 0, "ckpt_sha256": ""}


def save_state(state_path: Path, state: dict) -> None:
    tmp = state_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
    os.replace(tmp, state_path)


def load_manifest(target: ShipperTarget) -> dict:
    if target.exists("manifest.json"):
        raw = _with_retries(lambda: target.download_bytes("manifest.json"))
        return json.loads(raw.decode("utf-8"))
    return {"format_version": 1, "checkpoints": [], "wal_segments": []}


def save_manifest(target: ShipperTarget, manifest: dict) -> None:
    payload = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
    _with_retries(lambda: target.upload_bytes("manifest.json", payload))


def sync_once(data_dir: Path, target: ShipperTarget, state_path: Path) -> int:
    state = load_state(state_path)
    manifest = load_manifest(target)
    shipped = 0
    manifest_dirty = False

    ckpt_path = data_dir / "db.ckpt"
    if ckpt_path.exists():
        ckpt_bytes = ckpt_path.read_bytes()
        digest = _sha256_bytes(ckpt_bytes)
        if digest != state.get("ckpt_sha256"):
            ckpt_lsn = _parse_ckpt_lsn(ckpt_bytes)
            if ckpt_lsn is not None:
                ts = time.time()
                key = f"checkpoints/db_{int(ts)}_{ckpt_lsn}_{digest[:12]}.ckpt"
                if not any(c["sha256"] == digest for c in manifest["checkpoints"]):
                    _with_retries(lambda: target.upload_bytes(key, ckpt_bytes))
                    manifest["checkpoints"].append(
                        {
                            "key": key,
                            "sha256": digest,
                            "size": len(ckpt_bytes),
                            "ckpt_lsn": ckpt_lsn,
                            "timestamp": ts,
                        }
                    )
                    manifest_dirty = True
                    print(f"[shipper] Shipped checkpoint (lsn={ckpt_lsn}) -> {key}")
                state["ckpt_sha256"] = digest
                shipped += 1

    wal_path = data_dir / "db.wal"
    if wal_path.exists():
        wal_size = wal_path.stat().st_size
        offset = int(state.get("wal_offset", 0))
        if wal_size < offset:
            # WAL was rotated/truncated after a checkpoint
            offset = 0
        if wal_size > offset:
            with wal_path.open("rb") as f:
                f.seek(offset)
                raw_tail = f.read(wal_size - offset)
            frames, consumed = _scan_wal_frames(raw_tail)
            if consumed > 0 and frames:
                delta = raw_tail[:consumed]
                digest = _sha256_bytes(delta)
                seq = int(state.get("wal_seq", 0)) + 1
                min_lsn = min(fr[0] for fr in frames)
                max_lsn = max(fr[0] for fr in frames)
                ts = time.time()
                key = f"wal/seg_{seq:08d}_{min_lsn}_{max_lsn}.wal"
                _with_retries(lambda: target.upload_bytes(key, delta))
                manifest["wal_segments"].append(
                    {
                        "key": key,
                        "sha256": digest,
                        "size": len(delta),
                        "seq": seq,
                        "offset": offset,
                        "min_lsn": min_lsn,
                        "max_lsn": max_lsn,
                        "timestamp": ts,
                    }
                )
                manifest_dirty = True
                state["wal_offset"] = offset + consumed
                state["wal_seq"] = seq
                shipped += 1
                print(
                    f"[shipper] Shipped WAL segment (lsn={min_lsn}..{max_lsn}, {len(delta)} B) -> {key}"
                )

    if manifest_dirty:
        save_manifest(target, manifest)
    save_state(state_path, state)
    return shipped


def restore_backup(
    target: ShipperTarget,
    restore_dir: Path,
    target_lsn: Optional[int] = None,
    target_timestamp: Optional[float] = None,
) -> Dict[str, int]:
    """Restore a clean database directory from verified manifest artifacts."""
    manifest = load_manifest(target)
    ckpts = list(manifest.get("checkpoints", []))
    segs = sorted(manifest.get("wal_segments", []), key=lambda s: s["seq"])

    if target_timestamp is not None:
        ckpts = [c for c in ckpts if float(c["timestamp"]) <= target_timestamp]
        segs = [s for s in segs if float(s["timestamp"]) <= target_timestamp]

    if target_lsn is not None:
        ckpts = [c for c in ckpts if int(c["ckpt_lsn"]) <= target_lsn]

    if not ckpts:
        raise RuntimeError("No matching checkpoint found in manifest for restore target")

    chosen_ckpt = max(ckpts, key=lambda c: int(c["ckpt_lsn"]))
    ckpt_data = _with_retries(lambda: target.download_bytes(chosen_ckpt["key"]))
    if _sha256_bytes(ckpt_data) != chosen_ckpt["sha256"]:
        raise RuntimeError(f"SHA-256 mismatch on checkpoint {chosen_ckpt['key']}")

    ckpt_lsn = int(chosen_ckpt["ckpt_lsn"])
    effective_max_lsn = target_lsn if target_lsn is not None else (1 << 62)

    # Collect unique WAL frames strictly > ckpt_lsn and <= effective_max_lsn
    seen_lsns: set[int] = set()
    kept_frames: List[Tuple[int, bytes]] = []
    for seg in segs:
        if int(seg["max_lsn"]) <= ckpt_lsn:
            continue
        if target_lsn is not None and int(seg["min_lsn"]) > target_lsn:
            continue
        seg_data = _with_retries(lambda k=seg["key"]: target.download_bytes(k))
        if _sha256_bytes(seg_data) != seg["sha256"]:
            raise RuntimeError(f"SHA-256 mismatch on WAL segment {seg['key']}")
        frames, _ = _scan_wal_frames(seg_data)
        for lsn, _op_type, raw_frame in frames:
            if lsn <= ckpt_lsn or lsn > effective_max_lsn:
                continue
            if lsn not in seen_lsns:
                seen_lsns.add(lsn)
                kept_frames.append((lsn, raw_frame))

    kept_frames.sort(key=lambda item: item[0])

    restore_dir.mkdir(parents=True, exist_ok=True)
    ckpt_out = restore_dir / "db.ckpt"
    ckpt_tmp = restore_dir / "db.ckpt.tmp"
    ckpt_tmp.write_bytes(ckpt_data)
    os.replace(ckpt_tmp, ckpt_out)

    wal_out = restore_dir / "db.wal"
    wal_tmp = restore_dir / "db.wal.tmp"
    wal_tmp.write_bytes(b"".join(fr[1] for fr in kept_frames))
    os.replace(wal_tmp, wal_out)

    max_restored_lsn = kept_frames[-1][0] if kept_frames else ckpt_lsn
    print(
        f"[restore] Restored ckpt_lsn={ckpt_lsn}, wal_frames={len(kept_frames)}, "
        f"max_lsn={max_restored_lsn} -> {restore_dir}"
    )
    return {
        "ckpt_lsn": ckpt_lsn,
        "wal_frames": len(kept_frames),
        "max_lsn": max_restored_lsn,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Custom DB incremental WAL & checkpoint shipper + PITR restore"
    )
    parser.add_argument("--data-dir", default=".", help="Directory with db.wal & db.ckpt")
    parser.add_argument("--s3-bucket", default=None, help="S3 / R2 bucket name")
    parser.add_argument("--s3-prefix", default="customdb", help="S3 object key prefix")
    parser.add_argument("--endpoint-url", default=None, help="Custom S3/R2 endpoint URL")
    parser.add_argument("--dry-run-dir", default=None, help="Local directory target")
    parser.add_argument("--interval", type=float, default=2.0, help="Poll interval (s)")
    parser.add_argument("--once", action="store_true", help="Run one sync pass and exit")
    parser.add_argument("--restore", action="store_true", help="Restore from manifest")
    parser.add_argument("--restore-dir", default=None, help="Destination directory for --restore")
    parser.add_argument("--target-lsn", type=int, default=None, help="Target LSN for PITR")
    parser.add_argument("--target-timestamp", type=float, default=None, help="Target UNIX timestamp for PITR")
    args = parser.parse_args()

    data_dir = Path(args.data_dir).resolve()
    if args.s3_bucket:
        target: ShipperTarget = S3Target(args.s3_bucket, args.s3_prefix, args.endpoint_url)
    else:
        dry_dir = Path(args.dry_run_dir or (data_dir / "wal_archive"))
        target = LocalDryRunTarget(dry_dir)

    if args.restore:
        if not args.restore_dir:
            parser.error("--restore requires --restore-dir")
        restore_backup(
            target,
            Path(args.restore_dir).resolve(),
            target_lsn=args.target_lsn,
            target_timestamp=args.target_timestamp,
        )
        return

    state_path = data_dir / ".wal_shipper_state.json"
    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    while _RUNNING:
        sync_once(data_dir, target, state_path)
        if args.once:
            break
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
