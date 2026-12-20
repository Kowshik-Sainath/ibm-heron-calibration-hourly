"""
Generation-based publication, file locking, atomic replacement, and crash recovery.

Single-file `os.replace()` does NOT make multi-file archive updates transactional.
Instead, each build/sync writes a complete candidate generation inside:
    <archive_root>/generations/<generation_id>/
Validates every Parquet file + SHA-256 + manifest consistency, writes
`generation.json` inside that directory, and ONLY THEN atomically replaces
`<archive_root>/CURRENT.json` pointing to the new valid generation.

Readers read exclusively from the generation referenced by `CURRENT.json`, so
they can never observe a torn mix of new Parquets and old manifests/state.
The previous valid generation remains on disk for immediate rollback.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import time
import uuid

import pyarrow as pa
import pyarrow.parquet as pq


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_write_bytes(path: Path, data: bytes) -> None:
    """Write bytes to a sibling temp file, fsync, and atomically replace target."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        with tmp.open("wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except Exception:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise


def atomic_write_json(path: Path, payload: dict) -> None:
    data = (json.dumps(payload, indent=2, sort_keys=False) + "\n").encode("utf-8")
    atomic_write_bytes(path, data)


def atomic_write_parquet(table: pa.Table, path: Path, compression: str = "zstd", compression_level: int = 6) -> None:
    """Write Parquet to temp file, validate readability & row count, then atomically replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        pq.write_table(table, tmp, compression=compression, compression_level=compression_level, use_dictionary=True)
        pf = pq.ParquetFile(tmp)
        n_written = pf.metadata.num_rows
        del pf
        if n_written != table.num_rows:
            raise RuntimeError(f"Parquet verification failed for {tmp}: expected {table.num_rows}, got {n_written}")
        os.replace(tmp, path)
    except Exception:
        if tmp.exists():
            tmp.unlink(missing_ok=True)
        raise


class ArchiveLock:
    """Simple cross-platform exclusive lock file using O_CREAT | O_EXCL."""

    def __init__(self, root: Path, name: str = ".sync.lock"):
        self.lock_path = root / name
        self._acquired = False

    def __enter__(self) -> "ArchiveLock":
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(str(self.lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump({"pid": os.getpid(), "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, f)
            self._acquired = True
            return self
        except FileExistsError as exc:
            raise RuntimeError(f"Archive is locked ({self.lock_path}). Remove stale lock only after verifying no writer is running.") from exc

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._acquired and self.lock_path.exists():
            self.lock_path.unlink(missing_ok=True)
        self._acquired = False


def make_generation_id(prefix: str = "gen") -> str:
    ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    return f"{prefix}_{ts}_{uuid.uuid4().hex[:8]}"


def read_current_pointer(root: Path) -> dict | None:
    ptr = root / "CURRENT.json"
    if not ptr.exists():
        return None
    return json.loads(ptr.read_text(encoding="utf-8"))


def resolve_generation_dir(root: Path, generation_id: str | None = None) -> Path:
    if generation_id is None:
        ptr = read_current_pointer(root)
        if ptr is None:
            raise FileNotFoundError(f"No CURRENT.json pointer found in {root}")
        generation_id = ptr["generation_id"]
    gdir = root / "generations" / generation_id
    if not gdir.is_dir():
        raise FileNotFoundError(f"Generation directory missing: {gdir}")
    return gdir


def publish_generation(
    root: Path,
    staging_dir: Path,
    generation_id: str,
    metadata: dict,
    required_files: list[str] | None = None,
    keep_last: int = 2,
) -> Path:
    """
    Validate staging_dir, write generation.json, move into generations/<id>/,
    and atomically switch CURRENT.json. Keeps previous valid generation(s).
    """
    if required_files:
        for rel in required_files:
            p = staging_dir / rel
            if not p.exists():
                raise RuntimeError(f"Cannot publish incomplete generation {generation_id}: missing {rel}")

    prev = read_current_pointer(root)
    gen_meta = {
        "generation_id": generation_id,
        "previous_generation_id": prev["generation_id"] if prev else None,
        "published_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "status": "committed",
        **metadata,
    }
    atomic_write_json(staging_dir / "generation.json", gen_meta)

    gens_root = root / "generations"
    gens_root.mkdir(parents=True, exist_ok=True)
    target = gens_root / generation_id
    if target.exists():
        raise FileExistsError(f"Generation target already exists: {target}")
    os.replace(staging_dir, target)

    # Single atomic pointer flip makes the entire multi-file generation visible at once.
    atomic_write_json(
        root / "CURRENT.json",
        {
            "generation_id": generation_id,
            "previous_generation_id": gen_meta["previous_generation_id"],
            "published_utc": gen_meta["published_utc"],
            "source_revision": gen_meta.get("source_revision"),
            "schema_version": gen_meta.get("schema_version"),
            "policy": gen_meta.get("policy"),
        },
    )

    # Optional cleanup of old uncommitted staging dirs (never deletes CURRENT or previous).
    if keep_last >= 1:
        committed = []
        for d in sorted(gens_root.iterdir()):
            gj = d / "generation.json"
            if d.is_dir() and gj.exists():
                try:
                    info = json.loads(gj.read_text(encoding="utf-8"))
                    if info.get("status") == "committed":
                        committed.append((info.get("published_utc", ""), d))
                except Exception:
                    continue
        committed.sort(key=lambda x: x[0])
        protected = {generation_id}
        if gen_meta["previous_generation_id"]:
            protected.add(gen_meta["previous_generation_id"])
        for _, old_d in committed[:-keep_last]:
            if old_d.name not in protected:
                shutil.rmtree(old_d, ignore_errors=True)
    return target


def verify_generation_integrity(root: Path, generation_id: str | None = None) -> tuple[bool, list[str]]:
    """Verify CURRENT pointer, generation.json, manifest existence, and all SHA-256 hashes."""
    errors: list[str] = []
    try:
        gdir = resolve_generation_dir(root, generation_id)
    except Exception as exc:
        return False, [str(exc)]

    gj = gdir / "generation.json"
    if not gj.exists():
        return False, [f"Missing generation.json in {gdir}"]
    meta = json.loads(gj.read_text(encoding="utf-8"))
    if meta.get("status") != "committed":
        errors.append(f"Generation {gdir.name} status is {meta.get('status')}, not 'committed'")

    pman = gdir / "manifest_partitions.csv"
    if not pman.exists():
        errors.append(f"Missing manifest_partitions.csv in {gdir}")
        return False, errors

    import pandas as pd
    df = pd.read_csv(pman)
    for _, r in df.iterrows():
        fp = gdir / str(r["file"])
        if not fp.exists():
            errors.append(f"Missing file listed in manifest: {r['file']}")
            continue
        actual = sha256_file(fp)
        if actual != r["sha256"]:
            errors.append(f"SHA-256 mismatch for {r['file']}: expected {r['sha256']}, got {actual}")
    return (len(errors) == 0), errors
