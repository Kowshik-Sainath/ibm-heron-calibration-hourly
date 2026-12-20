"""
Incremental sync tool for C:/Users/reddy/Desktop/Quantum/calibration_data.

- Reads current last_snapshot_utc per backend from sync_state.json (or existing monthly Parquets).
- Downloads/reads a newer raw Parquet snapshot of phanerozoic/qiskit-calibration-drift.
- Appends ONLY hourly snapshots strictly AFTER each backend's last_snapshot_utc,
  preserving the EXACT fixed schema, ns standard time unit, missing/ceiling masking,
  and all review flags from build_calibration_archive.py.
- Appends ONLY new adjustment rows to adjustments.parquet (no duplicates).
- Updates validation_manifest.csv and permanently writes the new watermark to sync_state.json.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import build_calibration_archive as bca  # noqa: E402

STATE_PATH = os.path.join(HERE, "sync_state.json")
ADJ_PATH = os.path.join(HERE, "adjustments.parquet")
MANIFEST_PATH = os.path.join(HERE, "validation_manifest.csv")
BACKENDS = ["ibm_fez", "ibm_kingston", "ibm_marrakesh", "ibm_torino"]
IST_OFFSET = pd.Timedelta(hours=5, minutes=30)


def get_existing_last_snapshot(backend: str) -> pd.Timestamp | None:
    b_dir = os.path.join(HERE, backend)
    if not os.path.isdir(b_dir):
        return None
    files = sorted(f for f in os.listdir(b_dir) if f.endswith(".parquet"))
    if not files:
        return None
    last_file = os.path.join(b_dir, files[-1])
    ts = pq.read_table(last_file, columns=["snapshot_utc"]).column("snapshot_utc").to_pandas()
    return ts.max() if len(ts) else None


def build_hours_table(
    backend: str,
    df: pd.DataFrame,
    all_keys: list[tuple[str, int, int]],
    ticks: pd.DatetimeIndex,
) -> tuple[pa.Table, dict]:
    n_qubits = bca.BACKEND_N_QUBITS[backend]
    n_keys = len(all_keys)
    n_h = len(ticks)
    ticks_s = ticks.as_unit("s")
    m_us = ticks.to_numpy(dtype="datetime64[us]").view(np.int64)
    N = n_h * n_keys

    # Pre-group events by key
    df_s = df.sort_values("calibrated_time", kind="mergesort")
    key_arrays: dict[tuple[str, int, int], tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]] = {}
    for k, grp in df_s.groupby(["property", "qubit_a", "qubit_b"], observed=True):
        key_arrays[k] = (
            grp["calibrated_time"].to_numpy(dtype="datetime64[us]").view(np.int64),
            grp["value"].to_numpy(dtype=np.float64),
            grp["is_ceiling"].to_numpy(dtype=bool),
            grp["fbits"].to_numpy(dtype=np.int32),
        )

    k_props = np.array([k[0] for k in all_keys], dtype=object)
    k_scopes = np.array([bca.PROP_META[k[0]][0] for k in all_keys], dtype=object)
    k_units = np.array([bca.PROP_META[k[0]][1] for k in all_keys], dtype=object)
    k_qa = np.array([k[1] for k in all_keys], dtype=np.int16)
    k_qb = np.array([k[2] for k in all_keys], dtype=np.int16)
    k_stale_h = np.array([bca.STALE_HOURS.get(k[0], 96.0) for k in all_keys], dtype=np.float32)

    key_pos = {k: i for i, k in enumerate(all_keys)}
    t1_idx = np.array([key_pos[("T1", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    t2_idx = np.array([key_pos[("T2", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    cz_keys = [k for k in all_keys if k[0] == "cz_gate_error"]
    cz_pos = np.array([key_pos[k] for k in cz_keys], dtype=np.int32)
    cz_sx_a = np.array([key_pos[("sx_gate_error", k[1], -1)] for k in cz_keys], dtype=np.int32)
    cz_sx_b = np.array([key_pos[("sx_gate_error", k[2], -1)] for k in cz_keys], dtype=np.int32)

    val_mat = np.full((n_h, n_keys), np.nan, dtype=np.float64)
    cal_mat = np.full((n_h, n_keys), np.iinfo(np.int64).min, dtype=np.int64)
    miss_mat = np.ones((n_h, n_keys), dtype=bool)
    ceil_mat = np.zeros((n_h, n_keys), dtype=bool)
    fbit_mat = np.zeros((n_h, n_keys), dtype=np.int32)

    for j, k in enumerate(all_keys):
        arr = key_arrays.get(k)
        if arr is None:
            continue
        ct_arr, v_arr, c_arr, fb_arr = arr
        idx = np.searchsorted(ct_arr, m_us, side="right") - 1
        hit = idx >= 0
        if not hit.any():
            continue
        ih = idx[hit]
        miss_mat[hit, j] = False
        ceil_mat[hit, j] = c_arr[ih]
        cal_mat[hit, j] = ct_arr[ih]
        fbit_mat[hit, j] = fb_arr[ih]
        v_sel = v_arr[ih]
        v_sel[c_arr[ih]] = np.nan
        val_mat[hit, j] = v_sel

    age_mat = np.full((n_h, n_keys), np.nan, dtype=np.float32)
    valid_cal = ~miss_mat
    if valid_cal.any():
        hi_v, ji_v = np.where(valid_cal)
        age_mat[hi_v, ji_v] = ((m_us[hi_v] - cal_mat[hi_v, ji_v]) / 3.6e9).astype(np.float32)

    stale_mat = valid_cal & (age_mat > k_stale_h[None, :])
    fbit_mat[stale_mat] |= 1 << 12

    outage_h = (ticks >= bca.T_OUTAGE_START) & (ticks <= bca.T_OUTAGE_END)
    if outage_h.any():
        fbit_mat[outage_h, :] |= 1 << 14

    t1_v = val_mat[:, t1_idx]
    t2_v = val_mat[:, t2_idx]
    t_viol = np.isfinite(t1_v) & np.isfinite(t2_v) & (t2_v > 2.0 * t1_v)
    if t_viol.any():
        hi, qi = np.where(t_viol)
        fbit_mat[hi, t1_idx[qi]] |= 1 << 13
        fbit_mat[hi, t2_idx[qi]] |= 1 << 13

    if len(cz_pos):
        cv = val_mat[:, cz_pos]
        smax = np.fmax(val_mat[:, cz_sx_a], val_mat[:, cz_sx_b])
        gh_viol = np.isfinite(cv) & np.isfinite(smax) & (cv < smax)
        if gh_viol.any():
            hi, ci = np.where(gh_viol)
            fbit_mat[hi, cz_pos[ci]] |= 1 << 15

    has_warn = (fbit_mat & bca.WARN_MASK) != 0
    status_code = np.zeros((n_h, n_keys), dtype=np.int8)
    status_code[has_warn] = 1
    status_code[ceil_mat] = 2
    status_code[miss_mat] = 3
    status_lut = np.array(["ok", "flagged", "ceiling", "missing"], dtype=object)

    val_flat = val_mat.reshape(N)
    st_flat = status_code.reshape(N)
    assert np.isnan(val_flat[st_flat >= 2]).all(), "Missing/ceiling value not null!"
    assert np.isfinite(val_flat[st_flat <= 1]).all(), "Non-missing/non-ceiling value not finite!"

    snap_col = np.repeat(ticks_s.to_numpy(dtype="datetime64[s]"), n_keys)
    regime_h = np.where(ticks < bca.T_REGIME_CUT, "pre_2026-05-08", "post_2026-05-08")
    regime_col = np.repeat(regime_h, n_keys)

    tbl = pa.table(
        {
            "snapshot_utc": pa.array(snap_col, type=pa.timestamp("s", tz="UTC")),
            "backend": pa.array(np.full(N, backend, dtype=object), type=pa.string()),
            "property": pa.array(np.tile(k_props, n_h), type=pa.string()),
            "scope": pa.array(np.tile(k_scopes, n_h), type=pa.string()),
            "qubit_a": pa.array(np.tile(k_qa, n_h), type=pa.int16()),
            "qubit_b": pa.array(np.tile(k_qb, n_h), type=pa.int16()),
            "value": pa.array(val_flat, from_pandas=True, type=pa.float64()),
            "unit": pa.array(np.tile(k_units, n_h), type=pa.string()),
            "status": pa.array(status_lut[st_flat], type=pa.string()),
            "flags": pa.array(bca.decode_flags_cached(fbit_mat.reshape(N)), type=pa.string()),
            "calibrated_time": pa.array(cal_mat.reshape(N), mask=miss_mat.reshape(N), type=pa.timestamp("us", tz="UTC")),
            "age_hours": pa.array(age_mat.reshape(N), from_pandas=True, type=pa.float32()),
            "regime": pa.array(regime_col, type=pa.string()),
        },
        schema=bca.SNAPSHOT_ARROW_SCHEMA,
    )
    stats = {
        "t2_gt_2t1_cells": int(t_viol.sum()) * 2,
        "stale_cells": int(stale_mat.sum()),
    }
    return tbl, stats


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-parquet", required=True)
    ap.add_argument("--revision", required=True)
    ap.add_argument("--last-modified", required=True)
    args = ap.parse_args()

    # Expand T_MAX_SANE dynamically to current UTC + 1 day for future syncs
    now_utc = pd.Timestamp.now(tz="UTC")
    bca.T_MAX_SANE = now_utc + pd.Timedelta(days=1)

    dataset = ds.dataset(args.raw_parquet, format="parquet")
    man_df = pd.read_csv(MANIFEST_PATH)
    adj_existing = pd.read_parquet(ADJ_PATH) if os.path.exists(ADJ_PATH) else None
    new_adj_parts = []

    state_backends: dict[str, dict] = {}
    print(f"=== INCREMENTAL SYNC -> rev={args.revision} (lastModified={args.last_modified}) ===")

    for b in BACKENDS:
        prev_last = get_existing_last_snapshot(b)
        cols = ["backend", "property", "qubit_a", "qubit_b", "value", "observed_time", "calibrated_time"]
        flt = (ds.field("backend") == b) & ds.field("property").isin(bca.SCHEMA_PROPS)
        raw = dataset.to_table(columns=cols, filter=flt).to_pandas()
        raw_obs_max = raw["observed_time"].max()
        raw_cal_max = raw["calibrated_time"].max()
        max_hour = raw_obs_max.floor("h")

        # List 2026-12-20 distinct observed_time values if present
        d20 = raw[raw["observed_time"] >= pd.Timestamp("2026-12-20 00:00:00+00:00")]["observed_time"].sort_values().unique()
        print(f"\n[{b}] prev_last_snap={prev_last} | new_raw_obs_max={raw_obs_max} | new_raw_cal_max={raw_cal_max} | max_hour={max_hour}")
        if len(d20):
            print(f"  2026-12-20 observed_time ({len(d20)} polls): {str(d20[0])} .. {str(d20[-1])}")
        else:
            print("  2026-12-20 observed_time: NONE")

        if prev_last is not None and max_hour <= prev_last:
            print(f"  -> NO new full hours to push (already synced through {prev_last}).")
            state_backends[b] = {
                "last_snapshot_utc": prev_last.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "last_snapshot_ist": (prev_last + IST_OFFSET).strftime("%Y-%m-%dT%H:%M:%S+05:30"),
                "last_observed_time_utc": raw_obs_max.isoformat(),
                "last_calibrated_time_utc": raw_cal_max.isoformat(),
                "new_hours_added": 0,
            }
            del raw
            continue

        start_new = (prev_last + pd.Timedelta(hours=1)) if prev_last is not None else raw["observed_time"].min().floor("h")
        new_ticks = pd.date_range(start_new, max_hour, freq="1h", tz="UTC")
        print(f"  -> Pushing {len(new_ticks)} NEW hours: {new_ticks[0]} .. {new_ticks[-1]}")

        df, adj_df, ev_counts = bca.compute_event_flags_and_adjustments(raw, b)
        del raw
        all_keys = bca.build_canonical_keys(df, bca.BACKEND_N_QUBITS[b])

        # Filter adjustments strictly to rows not already in existing adjustments
        if adj_existing is not None and len(adj_df):
            key_c = ["backend", "property", "qubit_a", "qubit_b", "calibrated_time", "reason"]
            ex_sub = adj_existing[adj_existing["backend"] == b][key_c]
            ex_set = set(ex_sub.itertuples(index=False, name=None))
            keep_mask = [t not in ex_set for t in adj_df[key_c].itertuples(index=False, name=None)]
            adj_new = adj_df.loc[keep_mask].copy()
            print(f"  -> New adjustment rows: {len(adj_new):,d} (skipped {len(adj_df)-len(adj_new):,d} already logged)")
            if len(adj_new):
                new_adj_parts.append(adj_new)
        elif len(adj_df):
            new_adj_parts.append(adj_df)

        # Group new ticks by month and append cleanly (never touching existing hours!)
        for ym in sorted(new_ticks.strftime("%Y-%m").unique().tolist()):
            m_ticks = new_ticks[new_ticks.strftime("%Y-%m") == ym]
            new_tbl, st_extra = build_hours_table(b, df, all_keys, m_ticks)
            out_path = os.path.join(HERE, b, f"{b}_{ym}.parquet")
            if os.path.exists(out_path):
                old_tbl = pq.read_table(out_path)
                # Safety assertion: zero overlap!
                old_max = old_tbl.column("snapshot_utc").to_pandas().max()
                new_min = new_tbl.column("snapshot_utc").to_pandas().min()
                assert new_min > old_max, f"Overlap detected: old_max={old_max}, new_min={new_min}!"
                # Parquet v2 stores timestamp[s] as timestamp[ms]; align new_tbl to old_tbl.schema
                new_tbl = new_tbl.cast(old_tbl.schema)
                comb_tbl = pa.concat_tables([old_tbl, new_tbl])
                del old_tbl
            else:
                os.makedirs(os.path.dirname(out_path), exist_ok=True)
                comb_tbl = new_tbl
            pq.write_table(comb_tbl, out_path, compression="zstd", compression_level=6, use_dictionary=True)

            # Recompute manifest entry for this monthly file
            st_col = comb_tbl.column("status").to_pandas().value_counts().to_dict()
            h_cnt = comb_tbl.column("snapshot_utc").to_pandas().nunique()
            fsize = os.path.getsize(out_path)
            fhash = bca.sha256_file(out_path)

            row_entry = {
                "backend": b,
                "month": ym,
                "file": f"{b}/{b}_{ym}.parquet",
                "hours": int(h_cnt),
                "keys_per_hour": len(all_keys),
                "rows": int(comb_tbl.num_rows),
                "ok": int(st_col.get("ok", 0)),
                "flagged": int(st_col.get("flagged", 0)),
                "ceiling": int(st_col.get("ceiling", 0)),
                "missing": int(st_col.get("missing", 0)),
                "t2_gt_2t1_cells": int((man_df.loc[(man_df["backend"]==b)&(man_df["month"]==ym), "t2_gt_2t1_cells"].sum()) + st_extra["t2_gt_2t1_cells"]),
                "stale_cells": int((man_df.loc[(man_df["backend"]==b)&(man_df["month"]==ym), "stale_cells"].sum()) + st_extra["stale_cells"]),
                "bytes": fsize,
                "sha256": fhash,
                "raw_backend_events": ev_counts["raw_events"],
                "dup_dropped": ev_counts["dup_dropped"],
                "dir_pair_sym_violations": ev_counts["dir_pair_sym_violations"],
                "ro_triple_mismatch_events": ev_counts["ro_triple_mismatch_events"],
                "ro_off_8192_events": ev_counts["ro_off_8192_events"],
                "neg_obs_age_events": ev_counts["neg_obs_age_events"],
                "t12_sec_to_ns": ev_counts["t12_sec_to_ns"],
                "t12_us_to_ns": ev_counts["t12_us_to_ns"],
                "outlier_mad_z5_events": ev_counts["outlier_mad_z5_events"],
            }
            man_df = man_df[~((man_df["backend"] == b) & (man_df["month"] == ym))]
            man_df = pd.concat([man_df, pd.DataFrame([row_entry])], ignore_index=True)
            print(f"  -> Updated {b}_{ym}.parquet: +{len(m_ticks)} hrs -> total {h_cnt} hrs, {comb_tbl.num_rows:,d} rows, {fsize/1e6:.2f} MB")
            del comb_tbl, new_tbl

        del df
        new_last = new_ticks[-1]
        state_backends[b] = {
            "last_snapshot_utc": new_last.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "last_snapshot_ist": (new_last + IST_OFFSET).strftime("%Y-%m-%dT%H:%M:%S+05:30"),
            "last_observed_time_utc": raw_obs_max.isoformat(),
            "last_calibrated_time_utc": raw_cal_max.isoformat(),
            "new_hours_added": int(len(new_ticks)),
            "added_range_utc": f"{new_ticks[0].strftime('%Y-%m-%dT%H:%M:%SZ')} .. {new_ticks[-1].strftime('%Y-%m-%dT%H:%M:%SZ')}",
            "added_range_ist": f"{(new_ticks[0]+IST_OFFSET).strftime('%Y-%m-%dT%H:%M:%S+05:30')} .. {(new_ticks[-1]+IST_OFFSET).strftime('%Y-%m-%dT%H:%M:%S+05:30')}",
        }

    # Save updated adjustments.parquet
    if new_adj_parts:
        adj_comb = pd.concat([adj_existing] + new_adj_parts, ignore_index=True) if adj_existing is not None else pd.concat(new_adj_parts, ignore_index=True)
        adj_comb.to_parquet(ADJ_PATH, index=False, compression="zstd")
        print(f"\nUpdated adjustments.parquet: +{sum(len(x) for x in new_adj_parts):,d} rows -> {len(adj_comb):,d} total")
    else:
        print("\nNo new adjustment rows added.")

    # Save sorted manifest
    man_df = man_df.sort_values(["backend", "month"]).reset_index(drop=True)
    man_df.to_csv(MANIFEST_PATH, index=False)

    # Save permanent watermark state JSON
    state = {
        "dataset": "phanerozoic/qiskit-calibration-drift",
        "dataset_revision": args.revision,
        "hf_last_modified_utc": args.last_modified,
        "synced_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "synced_at_ist": (now_utc + IST_OFFSET).strftime("%Y-%m-%dT%H:%M:%S+05:30"),
        "backends": state_backends,
    }
    with open(STATE_PATH, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
    print(f"\n=== SAVED WATERMARK: {STATE_PATH} ===")
    print(json.dumps(state, indent=2))


if __name__ == "__main__":
    main()
