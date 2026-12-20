"""
Build a v2 generation-published IBM Heron calibration archive (Layer 1 events +
Layer 2 hourly snapshots + value-aware adjustments + split manifests).

Examples (Linux or Windows):
  # Staging build for ibm_fez 2026-12 with full preceding history for active state
  python -X utf8 build_calibration_archive.py \
      --raw-parquet /path/to/train.parquet \
      --out-dir /path/to/v2_staging \
      --revision dd20e3056deb71a57be16b5ca838aa8f76fb253b \
      --backends ibm_fez \
      --months 2026-12 \
      --policy retrospective
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path
import shutil
import sys
import time
import tracemalloc

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from calibration_pipeline import schema as S  # noqa: E402
from calibration_pipeline.events import RAW_REQUIRED_COLS, build_normalized_events  # noqa: E402
from calibration_pipeline.io_atomic import (  # noqa: E402
    ArchiveLock,
    atomic_write_json,
    atomic_write_parquet,
    make_generation_id,
    publish_generation,
    sha256_file,
)
from calibration_pipeline.manifest import build_partition_record, dedup_adjustments_table  # noqa: E402
from calibration_pipeline.snapshots import build_observed_hourly_keys, reconstruct_snapshots  # noqa: E402
from calibration_pipeline.units import UNIT_POLICY_VERSION, registry_as_records  # noqa: E402

LOG = logging.getLogger("build_calibration_archive")
IST_OFFSET = pd.Timedelta(hours=5, minutes=30)


def _parse_utc(ts_str: str | None) -> pd.Timestamp | None:
    if not ts_str:
        return None
    ts = pd.Timestamp(ts_str)
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def build_archive(
    raw_parquet: Path,
    out_root: Path,
    source_revision: str,
    backends: list[str],
    policy: str = "retrospective",
    materialize_causal: bool = False,
    months_filter: set[str] | None = None,
    as_of_utc: pd.Timestamp | None = None,
    clock_skew_hours: float = 24.0,
    keep_last: int = 2,
    track_memory: bool = False,
) -> dict:
    t_all = time.time()
    if track_memory:
        tracemalloc.start()

    max_sane_time = (
        as_of_utc + pd.Timedelta(hours=clock_skew_hours)
        if as_of_utc is not None
        else pd.Timestamp.now(tz="UTC") + pd.Timedelta(hours=clock_skew_hours)
    )
    out_root.mkdir(parents=True, exist_ok=True)
    gen_id = make_generation_id("gen")
    staging_dir = out_root / "_staging" / gen_id
    staging_dir.mkdir(parents=True, exist_ok=True)

    policies_to_write = [policy]
    if materialize_causal and "causal" not in policies_to_write:
        policies_to_write.append("causal")

    dataset = ds.dataset(str(raw_parquet), format="parquet")
    part_records: list[dict] = []
    backend_records: list[dict] = []
    adj_tables: list[pa.Table] = []
    state_backends: dict[str, dict] = {}
    required_files: list[str] = ["manifest_partitions.csv", "manifest_backends.csv", "adjustments.parquet", "sync_state.json", "unit_policy.json"]

    try:
        with ArchiveLock(out_root):
            for b in backends:
                tb = time.time()
                LOG.info("[%s] Loading raw Parquet (31 non-threshold properties)...", b)
                flt = (ds.field("backend") == b) & ds.field("property").isin(S.EVENT_PROPS)
                raw_tbl = dataset.to_table(columns=RAW_REQUIRED_COLS, filter=flt)
                raw_df = raw_tbl.to_pandas()
                del raw_tbl
                LOG.info("[%s] Loaded %s raw rows in %.1fs", b, f"{len(raw_df):,}", time.time() - tb)

                ev_tbl, adj_tbl, ev_stats = build_normalized_events(
                    raw_df=raw_df,
                    backend=b,
                    source_revision=source_revision,
                    max_sane_time=max_sane_time,
                    generation_id=gen_id,
                )
                del raw_df
                adj_tables.append(adj_tbl)

                # Write Layer 1 normalized event archive (ALL 31 properties preserved!)
                ev_rel = f"events/{b}/{b}_events.parquet"
                ev_path = staging_dir / ev_rel
                atomic_write_parquet(ev_tbl, ev_path)
                required_files.append(ev_rel)
                ev_stats["events_file"] = ev_rel
                ev_stats["events_bytes"] = int(ev_path.stat().st_size)
                ev_stats["events_sha256"] = sha256_file(ev_path)
                ev_stats["generation_id"] = gen_id

                ev_df = ev_tbl.to_pandas()
                del ev_tbl

                if len(ev_df) == 0:
                    backend_records.append(ev_stats)
                    continue

                obs_min = ev_df["observed_time"].min()
                obs_max = ev_df["observed_time"].max()
                cal_max = ev_df["calibrated_time"].max()
                t_start = obs_min.floor("h")
                t_end = obs_max.floor("h")
                all_ticks = pd.date_range(t_start, t_end, freq="1h", tz="UTC")
                all_months = sorted(all_ticks.strftime("%Y-%m").unique().tolist())
                target_months = [m for m in all_months if (months_filter is None or m in months_filter)]

                # Observed historical CZ edge set computed from FULL backend event history
                all_keys = build_observed_hourly_keys(ev_df, b)
                ev_stats["observed_hourly_keys"] = len(all_keys)
                ev_stats["observed_cz_edges_directed"] = int(sum(1 for k in all_keys if k[0] == "cz_gate_error"))
                ev_stats["first_observed_utc"] = obs_min.isoformat()
                ev_stats["last_observed_utc"] = obs_max.isoformat()
                ev_stats["last_calibrated_utc"] = cal_max.isoformat()
                backend_records.append(ev_stats)

                last_snap_written = None
                for pol in policies_to_write:
                    pol_prefix = "" if pol == "retrospective" else f"{pol}/"
                    for ym in target_months:
                        m_ticks = all_ticks[all_ticks.strftime("%Y-%m") == ym]
                        if len(m_ticks) == 0:
                            continue
                        # Pass FULL ev_df so preceding calibration events remain active!
                        snap_tbl, st = reconstruct_snapshots(
                            events_df=ev_df,
                            backend=b,
                            ticks=m_ticks,
                            policy=pol,
                            all_keys=all_keys,
                            source_revision=source_revision,
                        )
                        rel = f"{pol_prefix}{b}/{b}_{ym}.parquet"
                        out_path = staging_dir / rel
                        atomic_write_parquet(snap_tbl, out_path)
                        required_files.append(rel)
                        part_records.append(
                            build_partition_record(
                                parquet_path=out_path,
                                rel_path=rel,
                                backend=b,
                                month=ym,
                                policy=pol,
                                stats=st,
                                source_revision=source_revision,
                                generation_id=gen_id,
                            )
                        )
                        if pol == policy:
                            last_snap_written = m_ticks[-1]
                        LOG.info(
                            "  [%s/%s] %s: hrs=%d rows=%s ok=%d warn=%d ceil=%d miss=%d size=%.2fMB",
                            pol, b, ym, st["hours"], f"{st['rows']:,}",
                            st["ok"], st["warning"], st["ceiling"], st["missing"],
                            out_path.stat().st_size / 1e6,
                        )
                        del snap_tbl

                state_backends[b] = {
                    "last_snapshot_utc": last_snap_written.strftime("%Y-%m-%dT%H:%M:%SZ") if last_snap_written is not None else None,
                    "last_snapshot_ist": (last_snap_written + IST_OFFSET).strftime("%Y-%m-%dT%H:%M:%S+05:30") if last_snap_written is not None else None,
                    "last_observed_time_utc": obs_max.isoformat(),
                    "last_calibrated_time_utc": cal_max.isoformat(),
                    "months_materialized": target_months,
                    "policy": policy,
                }
                del ev_df

            # Deduplicated value-aware adjustments.parquet
            adj_comb = dedup_adjustments_table(adj_tables)
            atomic_write_parquet(adj_comb, staging_dir / "adjustments.parquet")

            # Split manifests (partition-level vs backend-level!)
            pman_df = pd.DataFrame(part_records)
            bman_df = pd.DataFrame(backend_records)
            pman_df.to_csv(staging_dir / "manifest_partitions.csv", index=False)
            bman_df.to_csv(staging_dir / "manifest_backends.csv", index=False)

            atomic_write_json(
                staging_dir / "unit_policy.json",
                {
                    "unit_policy_version": UNIT_POLICY_VERSION,
                    "registry": registry_as_records(),
                },
            )
            sync_state = {
                "dataset": "phanerozoic/qiskit-calibration-drift",
                "source_revision": source_revision,
                "schema_version": S.SCHEMA_VERSION,
                "unit_policy_version": UNIT_POLICY_VERSION,
                "generation_id": gen_id,
                "policy": policy,
                "policies_materialized": policies_to_write,
                "built_at_utc": pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
                "backends": state_backends,
            }
            atomic_write_json(staging_dir / "sync_state.json", sync_state)

            target = publish_generation(
                root=out_root,
                staging_dir=staging_dir,
                generation_id=gen_id,
                metadata={
                    "source_revision": source_revision,
                    "schema_version": S.SCHEMA_VERSION,
                    "unit_policy_version": UNIT_POLICY_VERSION,
                    "policy": policy,
                    "policies_materialized": policies_to_write,
                    "backends": backends,
                    "months_filter": sorted(months_filter) if months_filter else None,
                    "total_partitions": len(part_records),
                    "adjustments_rows": int(adj_comb.num_rows),
                },
                required_files=required_files,
                keep_last=keep_last,
            )
    except Exception:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        if track_memory:
            tracemalloc.stop()
        raise

    elapsed_s = time.time() - t_all
    peak_mb = None
    if track_memory:
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        peak_mb = peak_bytes / (1024 * 1024)

    summary = {
        "generation_id": gen_id,
        "generation_dir": str(target),
        "elapsed_seconds": round(elapsed_s, 2),
        "peak_traced_memory_mb": round(peak_mb, 2) if peak_mb is not None else None,
        "partitions_written": len(part_records),
        "total_partition_bytes": int(sum(r["bytes"] for r in part_records)),
        "total_events_bytes": int(sum(r.get("events_bytes", 0) for r in backend_records)),
        "adjustments_rows": int(adj_comb.num_rows),
        "adjustments_bytes": int((target / "adjustments.parquet").stat().st_size),
    }
    LOG.info("Published %s", json.dumps(summary))
    return summary


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser(description="Build v2 IBM Heron calibration archive.")
    ap.add_argument("--raw-parquet", required=True, type=Path, help="Path to upstream raw Hugging Face Parquet")
    ap.add_argument("--out-dir", required=True, type=Path, help="Output archive root directory (writes generations/ + CURRENT.json)")
    ap.add_argument("--revision", required=True, help="Pinned upstream Hugging Face commit SHA")
    ap.add_argument("--backends", nargs="+", default=list(S.BACKEND_N_QUBITS.keys()), choices=list(S.BACKEND_N_QUBITS.keys()))
    ap.add_argument("--months", nargs="*", default=None, help="Optional subset of YYYY-MM months to materialize")
    ap.add_argument("--policy", default="retrospective", choices=["retrospective", "causal"])
    ap.add_argument("--materialize-causal", action="store_true", help="Also materialize causal/ hourly Parquets")
    ap.add_argument("--as-of-utc", default=None, help="Optional reproducible validation cutoff timestamp (UTC ISO)")
    ap.add_argument("--clock-skew-hours", type=float, default=24.0)
    ap.add_argument("--keep-last", type=int, default=2)
    ap.add_argument("--track-memory", action="store_true")
    args = ap.parse_args()

    build_archive(
        raw_parquet=args.raw_parquet,
        out_root=args.out_dir,
        source_revision=args.revision,
        backends=args.backends,
        policy=args.policy,
        materialize_causal=args.materialize_causal,
        months_filter=set(args.months) if args.months else None,
        as_of_utc=_parse_utc(args.as_of_utc),
        clock_skew_hours=args.clock_skew_hours,
        keep_last=args.keep_last,
        track_memory=args.track_memory,
    )


if __name__ == "__main__":
    main()
