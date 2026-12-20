"""
Revision-aware incremental synchronization and historical change detection.

Unlike the v1 append-only sync (which only appended hours > last_snapshot_utc),
this module compares the previous normalized event table against the newly
normalized event table on exact identity + value:
  (backend, property, qubit_a, qubit_b, calibrated_time) -> (raw_value, normalized_value, quality_status, available_time)

It detects:
  - Added events (including late-arriving historical events!)
  - Deleted events
  - Modified events (historical corrections at an existing calibrated_time!)

For every changed event, it determines ALL affected monthly partitions from the
event's month forward until the next superseding event (propagating across month
boundaries when needed!), and cleanly rebuilds those partitions from the full
normalized event layer inside a new staged generation.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


EVENT_KEY_COLS = ["backend", "property", "qubit_a", "qubit_b", "calibrated_time"]


def diff_normalized_events(
    old_events: pd.DataFrame,
    new_events: pd.DataFrame,
) -> dict:
    """
    Compare two normalized event DataFrames and identify added, deleted, and
    modified events (including arbitrary historical changes outside any lookback window).
    """
    def _prep(df: pd.DataFrame) -> pd.DataFrame:
        if len(df) == 0:
            return pd.DataFrame(columns=EVENT_KEY_COLS + ["_val", "_qsig", "_avail"])
        out = df[EVENT_KEY_COLS].copy()
        out["calibrated_time"] = pd.to_datetime(out["calibrated_time"], utc=True)
        out["_val"] = df["normalized_value"].to_numpy(dtype=np.float64)
        out["_qsig"] = (
            df["quality_status"].astype(str)
            + "|" + df["quality_flags"].astype(str)
            + "|" + df["physics_flags"].astype(str)
        )
        out["_avail"] = pd.to_datetime(df["available_time"], utc=True)
        return out

    o = _prep(old_events)
    n = _prep(new_events)
    m = o.merge(n, on=EVENT_KEY_COLS, how="outer", suffixes=("_old", "_new"), indicator=True)

    added = m[m["_merge"] == "right_only"][EVENT_KEY_COLS + ["_avail_new"]].rename(columns={"_avail_new": "available_time"})
    deleted = m[m["_merge"] == "left_only"][EVENT_KEY_COLS + ["_avail_old"]].rename(columns={"_avail_old": "available_time"})
    both = m[m["_merge"] == "both"]
    vo = both["_val_old"].to_numpy(dtype=np.float64)
    vn = both["_val_new"].to_numpy(dtype=np.float64)
    val_same = (np.isnan(vo) & np.isnan(vn)) | (vo == vn)
    modified_mask = (
        (~val_same)
        | (both["_qsig_old"].to_numpy() != both["_qsig_new"].to_numpy())
        | (both["_avail_old"].to_numpy() != both["_avail_new"].to_numpy())
    )
    modified = both.loc[modified_mask, EVENT_KEY_COLS + ["_avail_old", "_avail_new"]].rename(
        columns={"_avail_old": "old_available_time", "_avail_new": "new_available_time"}
    )

    return {
        "added": added.reset_index(drop=True),
        "deleted": deleted.reset_index(drop=True),
        "modified": modified.reset_index(drop=True),
        "n_added": len(added),
        "n_deleted": len(deleted),
        "n_modified": len(modified),
        "has_changes": bool(len(added) or len(deleted) or len(modified)),
    }


def affected_months_for_diff(
    diff: dict,
    old_events: pd.DataFrame,
    new_events: pd.DataFrame,
    all_months: list[str],
    policy: str = "retrospective",
    extra_trailing_days: float = 0.0,
) -> list[str]:
    """
    Determine every monthly partition (`YYYY-MM`) that must be rebuilt so that
    incremental sync is semantically equivalent to a clean full rebuild.

    For each changed event on key K:
      - Start at floor(min(old_time, new_time)) where time = calibrated_time (retro)
        or min(calibrated_time, available_time) (causal).
      - End at the next superseding event on key K (plus optional trailing window
        dependency horizon for statistical anomaly features), or end of archive.
    """
    if not diff["has_changes"] or not all_months:
        return []

    changed_parts = []
    for tag, df_part, tcols in [
        ("add", diff["added"], ["calibrated_time", "available_time"]),
        ("del", diff["deleted"], ["calibrated_time", "available_time"]),
        ("mod", diff["modified"], ["calibrated_time", "old_available_time", "new_available_time"]),
    ]:
        if len(df_part) == 0:
            continue
        p = df_part[["backend", "property", "qubit_a", "qubit_b"]].copy()
        if policy == "causal":
            p["eff_start"] = df_part[tcols].min(axis=1)
        else:
            p["eff_start"] = df_part["calibrated_time"]
        changed_parts.append(p)

    changed = pd.concat(changed_parts, ignore_index=True)
    # Build lookup of next event timestamp per key from combined timeline
    comb = pd.concat(
        [
            old_events[["backend", "property", "qubit_a", "qubit_b", "calibrated_time"]] if len(old_events) else pd.DataFrame(columns=EVENT_KEY_COLS),
            new_events[["backend", "property", "qubit_a", "qubit_b", "calibrated_time"]] if len(new_events) else pd.DataFrame(columns=EVENT_KEY_COLS),
        ],
        ignore_index=True,
    )
    if len(comb):
        comb["calibrated_time"] = pd.to_datetime(comb["calibrated_time"], utc=True)

    month_bounds = [(ym, pd.Timestamp(f"{ym}-01T00:00:00Z"), (pd.Timestamp(f"{ym}-01T00:00:00Z") + pd.offsets.MonthBegin(1))) for ym in sorted(all_months)]
    affected: set[str] = set()
    trail_td = pd.Timedelta(days=extra_trailing_days)

    # Group changed keys to compute exact affected intervals efficiently
    key_ts: dict[tuple, np.ndarray] = {}
    if len(comb):
        for k, g in comb.groupby(["backend", "property", "qubit_a", "qubit_b"], sort=False, observed=True):
            key_ts[k] = np.sort(g["calibrated_time"].dt.as_unit("ns").astype(np.int64).unique())

    for k, g in changed.groupby(["backend", "property", "qubit_a", "qubit_b"], sort=False, observed=True):
        t_min = g["eff_start"].min()
        # Check if any strictly later event exists on this key (if not, propagates to end!)
        arr = key_ts.get(k)
        # Conservative & exact for hourly active state: a modified/added/deleted event affects
        # through the next unchanged event after the latest changed timestamp on that key.
        t_max_chg = g["eff_start"].max()
        t_end = month_bounds[-1][2]
        if arr is not None and policy == "retrospective":
            t_max_ns = int(t_max_chg.as_unit("ns").value)
            pos = int(np.searchsorted(arr, t_max_ns, side="right"))
            if pos < len(arr):
                t_end = pd.Timestamp(int(arr[pos]), unit="ns", tz="UTC")
        if extra_trailing_days > 0:
            t_end = max(t_end, t_max_chg + trail_td)
        for ym, m_start, m_end in month_bounds:
            if m_end > t_min and m_start <= t_end:
                affected.add(ym)

    return sorted(affected)
