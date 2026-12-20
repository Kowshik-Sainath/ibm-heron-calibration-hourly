"""
Separate, optional statistical anomaly detection module.

Design principles:
- Kept separate from basic event normalization so core archive builds have no
  mandatory dependency on full-history statistics.
- Explicitly distinguishes:
  * causal trailing-window statistics (eligible events satisfy available_time <= eval_time)
  * retrospective batch statistics (full history; NEVER for forecasting features)
- Configurable window length, minimum sample count, zero-MAD handling, self-exclusion,
  and deterministic tie handling.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

MAD_SCALE = 0.6744897501960817  # Phi^-1(3/4) for normal consistency


def compute_causal_trailing_mad_z(
    df: pd.DataFrame,
    properties: tuple[str, ...] = ("T1", "T2", "cz_gate_error", "sx_gate_error", "readout_error"),
    window_days: float = 30.0,
    min_samples: int = 10,
    z_threshold: float = 5.0,
    include_self: bool = False,
    use_log10: bool = True,
) -> pd.DataFrame:
    """
    Compute causal trailing-window robust z-scores per (backend, property, qubit_a, qubit_b).

    For each event i with availability timestamp `t_i = available_time[i]`:
      - Reference pool consists strictly of eligible events j on the same key with:
          t_i - window <= available_time[j] <= t_i   (if include_self=True)
          t_i - window <= available_time[j] <  t_i   (if include_self=False)
        (For exact-tie `available_time` when include_self=False, only strictly earlier
        timestamps enter the pool, making the result invariant to input row order!)
      - If len(pool) < min_samples: `outlier_status = "insufficient_history"`, z = NaN.
      - If MAD <= 1e-12: `outlier_status = "zero_mad"`, z = 0.0 if val == med else inf.
      - Otherwise: `z = 0.67448975 * |x - median| / MAD`.

    Returns a DataFrame aligned to the original index of `df` with columns:
      `trailing_ref_count`, `trailing_median`, `trailing_mad`, `trailing_robust_z`,
      `trailing_is_outlier`, `trailing_status`.
    """
    n = len(df)
    ref_cnt = np.zeros(n, dtype=np.int32)
    ref_med = np.full(n, np.nan, dtype=np.float64)
    ref_mad = np.full(n, np.nan, dtype=np.float64)
    rob_z = np.full(n, np.nan, dtype=np.float64)
    is_out = np.zeros(n, dtype=bool)
    status = np.full(n, "not_evaluated", dtype=object)

    if n == 0:
        return pd.DataFrame(
            {
                "trailing_ref_count": ref_cnt,
                "trailing_median": ref_med,
                "trailing_mad": ref_mad,
                "trailing_robust_z": rob_z,
                "trailing_is_outlier": is_out,
                "trailing_status": status,
            },
            index=df.index,
        )

    win_ns = int(window_days * 86400.0 * 1e9)
    props = df["property"].astype(str).to_numpy()
    vals = df["normalized_value"].to_numpy(dtype=np.float64)
    ceil_ok = ~df["quality_status"].isin(["ceiling_exact_1", "ambiguous_unit", "invalid", "missing"]).to_numpy()
    eligible = np.isin(props, list(properties)) & ceil_ok & np.isfinite(vals) & (vals > 0.0 if use_log10 else True)

    t_ns = pd.to_datetime(df["available_time"], utc=True).dt.as_unit("ns").astype(np.int64).to_numpy()
    work = pd.DataFrame(
        {
            "orig_pos": np.arange(n, dtype=np.int64),
            "backend": df["backend"].astype(str).to_numpy(),
            "property": props,
            "qubit_a": df["qubit_a"].to_numpy(dtype=np.int16),
            "qubit_b": df["qubit_b"].to_numpy(dtype=np.int16),
            "t_ns": t_ns,
            "ct_ns": pd.to_datetime(df["calibrated_time"], utc=True).dt.as_unit("ns").astype(np.int64).to_numpy(),
            "x": np.log10(np.where(vals > 0.0, vals, np.nan)) if use_log10 else vals,
            "eligible": eligible,
        }
    )
    work = work[work["eligible"]].sort_values(
        ["backend", "property", "qubit_a", "qubit_b", "t_ns", "ct_ns"], kind="mergesort"
    )

    for _, g in work.groupby(["backend", "property", "qubit_a", "qubit_b"], sort=False, observed=True):
        gt = g["t_ns"].to_numpy()
        gx = g["x"].to_numpy()
        gp = g["orig_pos"].to_numpy()
        m = len(gt)
        left = np.searchsorted(gt, gt - win_ns, side="left")
        right = np.searchsorted(gt, gt, side="right" if include_self else "left")
        for i in range(m):
            lo, hi = int(left[i]), int(right[i])
            pos = int(gp[i])
            cnt = hi - lo
            ref_cnt[pos] = cnt
            if cnt < min_samples:
                status[pos] = "insufficient_history"
                continue
            pool = gx[lo:hi]
            med = float(np.median(pool))
            mad = float(np.median(np.abs(pool - med)))
            ref_med[pos] = med
            ref_mad[pos] = mad
            diff = abs(float(gx[i]) - med)
            if mad <= 1e-12:
                status[pos] = "zero_mad"
                z = 0.0 if diff <= 1e-12 else float("inf")
                rob_z[pos] = z
                is_out[pos] = False  # zero-MAD flagged separately, not treated as normal z-outlier
            else:
                z = MAD_SCALE * diff / mad
                rob_z[pos] = z
                is_out[pos] = z > z_threshold
                status[pos] = "outlier" if is_out[pos] else "normal"

    return pd.DataFrame(
        {
            "trailing_ref_count": ref_cnt,
            "trailing_median": ref_med,
            "trailing_mad": ref_mad,
            "trailing_robust_z": rob_z,
            "trailing_is_outlier": is_out,
            "trailing_status": status,
        },
        index=df.index,
    )


def compute_retrospective_mad_z(
    df: pd.DataFrame,
    properties: tuple[str, ...] = ("T1", "T2", "cz_gate_error", "sx_gate_error", "readout_error"),
    z_threshold: float = 5.0,
) -> pd.Series:
    """
    Full-history retrospective robust log10 MAD z-score outlier indicator.
    WARNING: Uses future observations. NEVER use as a causal forecasting feature.
    """
    out = np.zeros(len(df), dtype=bool)
    if len(df) == 0:
        return pd.Series(out, index=df.index, name="retrospective_outlier_mad_z")
    props = df["property"].astype(str).to_numpy()
    vals = df["normalized_value"].to_numpy(dtype=np.float64)
    ok = (
        np.isin(props, list(properties))
        & (~df["quality_status"].isin(["ceiling_exact_1", "ambiguous_unit", "invalid", "missing"]).to_numpy())
        & np.isfinite(vals)
        & (vals > 0.0)
    )
    if not ok.any():
        return pd.Series(out, index=df.index, name="retrospective_outlier_mad_z")
    sub = df.loc[ok, ["backend", "property", "qubit_a", "qubit_b"]].copy()
    sub["lv"] = np.log10(vals[ok])
    keys = [sub["backend"], sub["property"], sub["qubit_a"], sub["qubit_b"]]
    med = sub.groupby(keys, observed=True)["lv"].transform("median")
    mad = (sub["lv"] - med).abs().groupby(keys, observed=True).transform("median")
    valid = mad > 1e-12
    rz = np.zeros(len(sub), dtype=np.float64)
    rz[valid] = MAD_SCALE * np.abs(sub.loc[valid, "lv"] - med[valid]) / mad[valid]
    out[np.where(ok)[0][rz > z_threshold]] = True
    return pd.Series(out, index=df.index, name="retrospective_outlier_mad_z")
