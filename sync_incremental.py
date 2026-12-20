"""
Revision-aware, generation-published incremental sync for v2 calibration archives.

Detects added, deleted, and modified calibration events across ALL historical
timestamps by comparing the previous generation's normalized event table against
the newly normalized event table, then rebuilds every affected monthly partition
(propagating across month boundaries until superseded) into a new atomic generation.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
import shutil
import sys
import time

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
    resolve_generation_dir,
    sha256_file,
)
from calibration_pipeline.manifest import (  # noqa: E402
    build_partition_record,
    dedup_adjustments_table,
    recompute_partition_stats_from_disk,
)
from calibration_pipeline.snapshots import build_observed_hourly_keys, reconstruct_snapshots  # noqa: E402
from calibration_pipeline.sync import affected_months_for_diff, diff_normalized_events  # noqa: E402
from calibration_pipeline.units import UNIT_POLICY_VERSION, registry_as_records  # noqa: E402

LOG = logging.getLogger("sync_incremental")
IST_OFFSET = pd.Timedelta(hours=5, minutes=30)


def sync_archive(
    raw_parquet: Path,
    archive_root: Path,
    source_revision: str,
    backends: list[str] | None = None,
    policy: str = "retrospective",
    as_of_utc: pd.Timestamp | None = None,
    clock_skew_hours: float = 24.0,
    keep_last: int = 2,
    extra_trailing_days: float = 0.0,
) -> dict:
    t0 = time.time()
    prev_gen_dir = resolve_generation_dir(archive_root)
    prev_state = json.loads((prev_gen_dir / "sync_state.json").read_text(encoding="utf-8"))
    prev_pman = pd.read_csv(prev_gen_dir / "manifest_partitions.csv")
    prev_bman = pd.read_csv(prev_gen_dir / "manifest_backends.csv")
    prev_adj = pq.read_table(prev_gen_dir / "adjustments.parquet")

    if backends is None:
        backends = list(prev_state.get("backends", {}).keys()) or list(S.BACKEND_N_QUBITS.keys())

    # Validate sync_state.json vs on-disk manifest loudly
    for b in backends:
        if b in prev_state.get("backends", {}):
            state_last = prev_state["backends"][b].get("last_snapshot_utc")
            sub = prev_pman[(prev_pman["backend"] == b) & (prev_pman["policy"] == policy)]
            if len(sub) and state_last is None:
                LOG.warning("[%s] sync_state.json missing last_snapshot_utc despite %d partitions on disk", b, len(sub))

    max_sane_time = (
        as_of_utc + pd.Timedelta(hours=clock_skew_hours)
        if as_of_utc is not None
        else pd.Timestamp.now(tz="UTC") + pd.Timedelta(hours=clock_skew_hours)
    )

    gen_id = make_generation_id("sync")
    staging_dir = archive_root / "_staging" / gen_id
    staging_dir.mkdir(parents=True, exist_ok=True)
    dataset = ds.dataset(str(raw_parquet), format="parquet")

    part_records: list[dict] = []
    backend_records: list[dict] = []
    adj_tables: list[pa.Table] = [prev_adj]
    state_backends: dict[str, dict] = {}
    required_files = ["manifest_partitions.csv", "manifest_backends.csv", "adjustments.parquet", "sync_state.json", "unit_policy.json"]
    diff_summary: dict[str, dict] = {}

    try:
        with ArchiveLock(archive_root):
            for b in backends:
                flt = (ds.field("backend") == b) & ds.field("property").isin(S.EVENT_PROPS)
                raw_df = dataset.to_table(columns=RAW_REQUIRED_COLS, filter=flt).to_pandas()
                new_ev_tbl, new_adj_tbl, ev_stats = build_normalized_events(
                    raw_df=raw_df,
                    backend=b,
                    source_revision=source_revision,
                    max_sane_time=max_sane_time,
                    generation_id=gen_id,
                )
                del raw_df
                adj_tables.append(new_adj_tbl)
                new_ev_df = new_ev_tbl.to_pandas()

                prev_ev_path = prev_gen_dir / f"events/{b}/{b}_events.parquet"
                if prev_ev_path.exists():
                    old_ev_df = pq.read_table(prev_ev_path).to_pandas()
                else:
                    old_ev_df = pd.DataFrame(columns=[f.name for f in S.EVENT_ARROW_SCHEMA])

                diff = diff_normalized_events(old_ev_df, new_ev_df)
                diff_summary[b] = {
                    "added": diff["n_added"],
                    "deleted": diff["n_deleted"],
                    "modified": diff["n_modified"],
                }
                LOG.info(
                    "[%s] Event diff vs %s: +%d added, -%d deleted, ~%d modified",
                    b, prev_gen_dir.name, diff["n_added"], diff["n_deleted"], diff["n_modified"],
                )

                ev_rel = f"events/{b}/{b}_events.parquet"
                ev_path = staging_dir / ev_rel
                atomic_write_parquet(new_ev_tbl, ev_path)
                required_files.append(ev_rel)
                ev_stats["events_file"] = ev_rel
                ev_stats["events_bytes"] = int(ev_path.stat().st_size)
                ev_stats["events_sha256"] = sha256_file(ev_path)
                ev_stats["generation_id"] = gen_id
                del new_ev_tbl

                obs_min = new_ev_df["observed_time"].min()
                obs_max = new_ev_df["observed_time"].max()
                cal_max = new_ev_df["calibrated_time"].max()
                all_ticks = pd.date_range(obs_min.floor("h"), obs_max.floor("h"), freq="1h", tz="UTC")
                all_months = sorted(all_ticks.strftime("%Y-%m").unique().tolist())

                # Determine affected months (respecting prior materialized subset if staged)
                prev_b_parts = prev_pman[(prev_pman["backend"] == b) & (prev_pman["policy"] == policy)]
                prev_months = sorted(prev_b_parts["month"].astype(str).unique().tolist())
                prev_last_m = prev_months[-1] if prev_months else None
                new_tail_months = [m for m in all_months if (prev_last_m is None or m > prev_last_m)]

                # Only rebuild months inside prior materialized scope + any brand-new tail months
                scope_months = sorted(set(prev_months) | set(new_tail_months))
                changed_months = affected_months_for_diff(
                    diff=diff,
                    old_events=old_ev_df,
                    new_events=new_ev_df,
                    all_months=scope_months,
                    policy=policy,
                    extra_trailing_days=extra_trailing_days,
                )
                rebuild_set = set(changed_months) | set(new_tail_months)

                # If observed CZ edge key set grew, rebuild all scoped months for fixed-schema parity
                all_keys = build_observed_hourly_keys(new_ev_df, b)
                prev_kph = int(prev_b_parts["keys_per_hour"].iloc[0]) if len(prev_b_parts) else len(all_keys)
                if len(all_keys) != prev_kph:
                    LOG.info("[%s] Observed key count changed (%d -> %d); rebuilding all scoped months", b, prev_kph, len(all_keys))
                    rebuild_set = set(scope_months)

                ev_stats["observed_hourly_keys"] = len(all_keys)
                ev_stats["observed_cz_edges_directed"] = int(sum(1 for k in all_keys if k[0] == "cz_gate_error"))
                ev_stats["first_observed_utc"] = obs_min.isoformat()
                ev_stats["last_observed_utc"] = obs_max.isoformat()
                ev_stats["last_calibrated_utc"] = cal_max.isoformat()
                backend_records.append(ev_stats)

                pol_prefix = "" if policy == "retrospective" else f"{policy}/"
                for ym in scope_months:
                    rel = f"{pol_prefix}{b}/{b}_{ym}.parquet"
                    dst = staging_dir / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    prev_file = prev_gen_dir / rel

                    if ym not in rebuild_set and prev_file.exists():
                        # Unchanged partition: copy verbatim & recompute manifest record honestly
                        shutil.copy2(prev_file, dst)
                        st = recompute_partition_stats_from_disk(dst)
                    else:
                        m_ticks = all_ticks[all_ticks.strftime("%Y-%m") == ym]
                        if len(m_ticks) == 0:
                            continue
                        snap_tbl, st = reconstruct_snapshots(
                            events_df=new_ev_df,
                            backend=b,
                            ticks=m_ticks,
                            policy=policy,
                            all_keys=all_keys,
                            source_revision=source_revision,
                        )
                        atomic_write_parquet(snap_tbl, dst)
                        del snap_tbl

                    required_files.append(rel)
                    part_records.append(
                        build_partition_record(
                            parquet_path=dst,
                            rel_path=rel,
                            backend=b,
                            month=ym,
                            policy=policy,
                            stats=st,
                            source_revision=source_revision,
                            generation_id=gen_id,
                        )
                    )

                last_m = scope_months[-1] if scope_months else None
                last_tick = all_ticks[all_ticks.strftime("%Y-%m") == last_m][-1] if last_m else None
                state_backends[b] = {
                    "last_snapshot_utc": last_tick.strftime("%Y-%m-%dT%H:%M:%SZ") if last_tick is not None else None,
                    "last_snapshot_ist": (last_tick + IST_OFFSET).strftime("%Y-%m-%dT%H:%M:%S+05:30") if last_tick is not None else None,
                    "last_observed_time_utc": obs_max.isoformat(),
                    "last_calibrated_time_utc": cal_max.isoformat(),
                    "months_materialized": scope_months,
                    "rebuilt_months": sorted(rebuild_set),
                    "policy": policy,
                }
                del old_ev_df, new_ev_df

            adj_comb = dedup_adjustments_table(adj_tables)
            atomic_write_parquet(adj_comb, staging_dir / "adjustments.parquet")

            pd.DataFrame(part_records).sort_values(["policy", "backend", "month"]).to_csv(
                staging_dir / "manifest_partitions.csv", index=False
            )
            pd.DataFrame(backend_records).sort_values(["backend"]).to_csv(
                staging_dir / "manifest_backends.csv", index=False
            )
            atomic_write_json(
                staging_dir / "unit_policy.json",
                {"unit_policy_version": UNIT_POLICY_VERSION, "registry": registry_as_records()},
            )
            sync_state = {
                "dataset": "phanerozoic/qiskit-calibration-drift",
                "source_revision": source_revision,
                "previous_source_revision": prev_state.get("source_revision"),
                "schema_version": S.SCHEMA_VERSION,
                "unit_policy_version": UNIT_POLICY_VERSION,
                "generation_id": gen_id,
                "policy": policy,
                "synced_at_utc": pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%dT%H:%M:%SZ"),
                "diff_summary": diff_summary,
                "backends": state_backends,
            }
            atomic_write_json(staging_dir / "sync_state.json", sync_state)

            target = publish_generation(
                root=archive_root,
                staging_dir=staging_dir,
                generation_id=gen_id,
                metadata={
                    "source_revision": source_revision,
                    "schema_version": S.SCHEMA_VERSION,
                    "unit_policy_version": UNIT_POLICY_VERSION,
                    "policy": policy,
                    "diff_summary": diff_summary,
                    "total_partitions": len(part_records),
                    "adjustments_rows": int(adj_comb.num_rows),
                },
                required_files=required_files,
                keep_last=keep_last,
            )
    except Exception:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
        raise

    return {
        "generation_id": gen_id,
        "generation_dir": str(target),
        "elapsed_seconds": round(time.time() - t0, 2),
        "diff_summary": diff_summary,
        "rebuilt_months": {b: state_backends[b]["rebuilt_months"] for b in backends},
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ap = argparse.ArgumentParser(description="Revision-aware incremental sync for v2 calibration archive.")
    ap.add_argument("--raw-parquet", required=True, type=Path)
    ap.add_argument("--archive-dir", required=True, type=Path)
    ap.add_argument("--revision", required=True)
    ap.add_argument("--backends", nargs="*", default=None)
    ap.add_argument("--policy", default="retrospective", choices=["retrospective", "causal"])
    ap.add_argument("--as-of-utc", default=None)
    ap.add_argument("--clock-skew-hours", type=float, default=24.0)
    ap.add_argument("--keep-last", type=int, default=2)
    args = ap.parse_args()

    as_of = pd.Timestamp(args.as_of_utc) if args.as_of_utc else None
    if as_of is not None and as_of.tzinfo is None:
        as_of = as_of.tz_localize("UTC")

    res = sync_archive(
        raw_parquet=args.raw_parquet,
        archive_root=args.archive_dir,
        source_revision=args.revision,
        backends=args.backends,
        policy=args.policy,
        as_of_utc=as_of,
        clock_skew_hours=args.clock_skew_hours,
        keep_last=args.keep_last,
    )
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
