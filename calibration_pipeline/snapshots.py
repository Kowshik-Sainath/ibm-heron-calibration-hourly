"""
Shared snapshot reconstruction engine supporting BOTH:
  - `retrospective`: latest event with `calibrated_time <= snapshot_utc`.
  - `causal` (collector-causal): among events with `available_time <= snapshot_utc`
    (where `available_time = max(calibrated_time, first_observed_time)`), select the
    event with the **latest `calibrated_time`** (NOT latest `available_time`!).

This guarantees late-arriving older calibrations NEVER overwrite a more recent
already-available calibration.

NOTE: `collector-causal` availability reflects the upstream GitHub Action polling
schedule (~30 min), NOT exact live IBM Quantum API publication time.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa

from . import schema as S


def _encode_bitmask_list(str_series: pd.Series, lut: tuple[tuple[int, str], ...]) -> np.ndarray:
    """Encode pipe-delimited flag string Series back to int32 bitmask array."""
    name_to_bit = {name: bit for bit, name in lut}
    cache: dict[str, int] = {"": 0}
    out = np.zeros(len(str_series), dtype=np.int32)
    for i, s in enumerate(str_series.fillna("").tolist()):
        code = cache.get(s)
        if code is None:
            code = 0
            if s:
                for tok in s.split("|"):
                    code |= name_to_bit.get(tok, 0)
            cache[s] = code
        out[i] = code
    return out


def build_observed_hourly_keys(events_df: pd.DataFrame, backend: str) -> list[tuple[str, int, int]]:
    """
    Build the 19-property IBM-parity key list from observed historical CZ edges.

    NOTE: Observed historical CZ edges represent calibrated edges seen in the dataset,
    NOT an authoritative current IBM `backend.target` coupling map or operational status.
    """
    n_qubits = S.BACKEND_N_QUBITS[backend]
    keys: list[tuple[str, int, int]] = []
    for p in S.HOURLY_PROPS_1Q:
        for q in range(n_qubits):
            keys.append((p, q, -1))
    cz_sub = events_df.loc[events_df["property"] == "cz_gate_error", ["qubit_a", "qubit_b"]].drop_duplicates()
    edges = sorted(zip(cz_sub["qubit_a"].astype(int).tolist(), cz_sub["qubit_b"].astype(int).tolist()))
    for p in S.HOURLY_PROPS_2Q:
        for a, b in edges:
            keys.append((p, a, b))
    return keys


def _causal_select_indices(
    ct_ns: np.ndarray,
    avail_ns: np.ndarray,
    ticks_ns: np.ndarray,
) -> np.ndarray:
    """
    For each tick t in `ticks_ns`, return the index of the event with the
    MAXIMUM `calibrated_time` among all eligible events satisfying `available_time <= t`
    (returns -1 if none are eligible).

    Deterministic tie-breaking: events must already be sorted by
    `(available_time, calibrated_time)` ascending; strict `>=` keeps the latest
    `calibrated_time` (and deterministically the last tied row).
    """
    n_ev = len(ct_ns)
    n_t = len(ticks_ns)
    out = np.full(n_t, -1, dtype=np.int64)
    if n_ev == 0 or n_t == 0:
        return out

    # Precompute prefix-max (best event index seen so far as `available_time` advances!)
    best_idx = np.empty(n_ev, dtype=np.int64)
    cur_best = 0
    cur_max_ct = ct_ns[0]
    best_idx[0] = 0
    for i in range(1, n_ev):
        if ct_ns[i] >= cur_max_ct:
            cur_max_ct = ct_ns[i]
            cur_best = i
        best_idx[i] = cur_best

    pos = np.searchsorted(avail_ns, ticks_ns, side="right") - 1
    hit = pos >= 0
    out[hit] = best_idx[pos[hit]]
    return out


def reconstruct_snapshots(
    events_df: pd.DataFrame,
    backend: str,
    ticks: pd.DatetimeIndex,
    policy: str = "retrospective",
    all_keys: list[tuple[str, int, int]] | None = None,
    source_revision: str = "",
) -> tuple[pa.Table, dict]:
    """
    Reconstruct hourly (or arbitrary UTC timestamp) snapshots from normalized events.

    Parameters
    ----------
    events_df : DataFrame containing normalized events (all preceding history needed
                for active values MUST be included; do not truncate to the target month).
    backend   : Backend identifier.
    ticks     : UTC DatetimeIndex of snapshot timestamps.
    policy    : "retrospective" or "causal" (collector-causal).
    """
    if policy not in ("retrospective", "causal"):
        raise ValueError(f"Unsupported policy '{policy}'. Use 'retrospective' or 'causal'.")
    if ticks.tz is None:
        ticks = ticks.tz_localize("UTC")
    else:
        ticks = ticks.tz_convert("UTC")

    n_qubits = S.BACKEND_N_QUBITS[backend]
    sub_df = events_df.loc[events_df["property"].isin(S.HOURLY_PROPS)].copy()
    if all_keys is None:
        all_keys = build_observed_hourly_keys(sub_df, backend)
    n_keys = len(all_keys)
    n_h = len(ticks)
    N = n_h * n_keys

    if len(sub_df):
        sub_df["qubit_a"] = sub_df["qubit_a"].astype(np.int16)
        sub_df["qubit_b"] = sub_df["qubit_b"].astype(np.int16)
        sub_df["qbits"] = _encode_bitmask_list(sub_df["quality_flags"], S.QUALITY_FLAG_NAMES)
        sub_df["pbits"] = _encode_bitmask_list(sub_df["physics_flags"], S.PHYSICS_FLAG_NAMES)
        sub_df["hbits"] = _encode_bitmask_list(sub_df["heuristic_flags"], S.HEURISTIC_FLAG_NAMES)
        sub_df["ct_us"] = pd.to_datetime(sub_df["calibrated_time"], utc=True).dt.as_unit("us").astype(np.int64)
        sub_df["fo_us"] = pd.to_datetime(sub_df["first_observed_time"], utc=True).dt.as_unit("us").astype(np.int64)
        sub_df["av_us"] = pd.to_datetime(sub_df["available_time"], utc=True).dt.as_unit("us").astype(np.int64)
        # Sort order depends on policy for fast vectorized lookup & determinism
        if policy == "retrospective":
            sub_df = sub_df.sort_values(["property", "qubit_a", "qubit_b", "ct_us", "av_us"], kind="mergesort")
        else:
            sub_df = sub_df.sort_values(["property", "qubit_a", "qubit_b", "av_us", "ct_us"], kind="mergesort")

    # Pre-group per key
    key_arrays: dict[tuple[str, int, int], tuple] = {}
    if len(sub_df):
        for k, grp in sub_df.groupby(["property", "qubit_a", "qubit_b"], sort=False, observed=True):
            key_arrays[k] = (
                grp["ct_us"].to_numpy(dtype=np.int64),
                grp["fo_us"].to_numpy(dtype=np.int64),
                grp["av_us"].to_numpy(dtype=np.int64),
                grp["normalized_value"].to_numpy(dtype=np.float64),
                grp["quality_status"].to_numpy(dtype=object),
                grp["ceiling_class"].to_numpy(dtype=object),
                grp["qbits"].to_numpy(dtype=np.int32),
                grp["pbits"].to_numpy(dtype=np.int32),
                grp["hbits"].to_numpy(dtype=np.int32),
            )

    ticks_us = ticks.as_unit("us").asi8
    k_props = np.array([k[0] for k in all_keys], dtype=object)
    k_scopes = np.array([S.HOURLY_PROP_META[k[0]][0] for k in all_keys], dtype=object)
    k_units = np.array([S.HOURLY_PROP_META[k[0]][1] for k in all_keys], dtype=object)
    k_qa = np.array([k[1] for k in all_keys], dtype=np.int16)
    k_qb = np.array([k[2] for k in all_keys], dtype=np.int16)
    k_stale_h = np.array([S.STALE_HOURS.get(k[0], 96.0) for k in all_keys], dtype=np.float64)

    # Status codes: 0=ok, 1=warning, 2=ceiling, 3=missing, 4=ambiguous_unit, 5=invalid
    STATUS_MAP = {"ok": 0, "warning": 1, "ceiling": 2, "missing": 3, "ambiguous_unit": 4, "invalid": 5}
    STATUS_LUT = np.array(["ok", "warning", "ceiling", "missing", "ambiguous_unit", "invalid"], dtype=object)

    val_mat = np.full((n_h, n_keys), np.nan, dtype=np.float64)
    ct_mat = np.full((n_h, n_keys), 0, dtype=np.int64)
    fo_mat = np.full((n_h, n_keys), 0, dtype=np.int64)
    av_mat = np.full((n_h, n_keys), 0, dtype=np.int64)
    miss_mat = np.ones((n_h, n_keys), dtype=bool)
    status_mat = np.full((n_h, n_keys), 3, dtype=np.int8)
    ceil_cls_mat = np.full((n_h, n_keys), "none", dtype=object)
    qbit_mat = np.zeros((n_h, n_keys), dtype=np.int32)
    pbit_mat = np.zeros((n_h, n_keys), dtype=np.int32)
    hbit_mat = np.zeros((n_h, n_keys), dtype=np.int32)

    for j, k in enumerate(all_keys):
        arr = key_arrays.get(k)
        if arr is None:
            continue
        ct_a, fo_a, av_a, v_a, st_a, cc_a, qb_a, pb_a, hb_a = arr
        if policy == "retrospective":
            idx = np.searchsorted(ct_a, ticks_us, side="right") - 1
        else:
            idx = _causal_select_indices(ct_a, av_a, ticks_us)
        hit = idx >= 0
        if not hit.any():
            continue
        ih = idx[hit]
        miss_mat[hit, j] = False
        ct_mat[hit, j] = ct_a[ih]
        fo_mat[hit, j] = fo_a[ih]
        av_mat[hit, j] = av_a[ih]
        qbit_mat[hit, j] = qb_a[ih]
        pbit_mat[hit, j] = pb_a[ih]
        hbit_mat[hit, j] = hb_a[ih]
        cc_sel = cc_a[ih]
        ceil_cls_mat[hit, j] = cc_sel
        st_codes = np.array([STATUS_MAP.get(s, 1) for s in st_a[ih]], dtype=np.int8)
        status_mat[hit, j] = st_codes

        # Mask value to NaN ONLY for missing (3), gate ceiling (2), ambiguous_unit (4), invalid (5).
        # Preserve readout exact 1.0 and near-ceiling [0.999, 1.0)!
        v_sel = v_a[ih].copy()
        v_sel[st_codes >= 2] = np.nan
        val_mat[hit, j] = v_sel

    # Age in hours (float64 for full precision even at >10,000h)
    valid_cal = ~miss_mat
    age_mat = np.full((n_h, n_keys), np.nan, dtype=np.float64)
    if valid_cal.any():
        hi_v, ji_v = np.where(valid_cal)
        age_mat[hi_v, ji_v] = (ticks_us[hi_v] - ct_mat[hi_v, ji_v]) / 3.6e9

    # Staleness flag
    stale_mat = valid_cal & (age_mat > k_stale_h[None, :])
    qbit_mat[stale_mat] |= S.QF_STALE

    # Outage window flag (diagnostic)
    t_out_s = pd.Timestamp(S.OUTAGE_START_UTC)
    t_out_e = pd.Timestamp(S.OUTAGE_END_UTC)
    outage_h = (ticks >= t_out_s) & (ticks <= t_out_e)
    if outage_h.any():
        qbit_mat[outage_h, :] |= S.QF_OUTAGE_NOV2026

    # Key lookup for cross-property checks
    key_pos = {k: i for i, k in enumerate(all_keys)}
    t1_idx = np.array([key_pos[("T1", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    t2_idx = np.array([key_pos[("T2", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    t1_v = val_mat[:, t1_idx]
    t2_v = val_mat[:, t2_idx]
    t_viol = np.isfinite(t1_v) & np.isfinite(t2_v) & (t2_v > 2.0 * t1_v)
    if t_viol.any():
        hi, qi = np.where(t_viol)
        pbit_mat[hi, t1_idx[qi]] |= S.PF_T2_GT_2T1
        pbit_mat[hi, t2_idx[qi]] |= S.PF_T2_GT_2T1

    # Mixed calibrated_time check across readout triple (readout_error, p01, p10)
    re_idx = np.array([key_pos[("readout_error", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    p01_idx = np.array([key_pos[("prob_meas0_prep1", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    p10_idx = np.array([key_pos[("prob_meas1_prep0", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    all_ro_present = (~miss_mat[:, re_idx]) & (~miss_mat[:, p01_idx]) & (~miss_mat[:, p10_idx])
    ro_mixed = all_ro_present & (
        (ct_mat[:, re_idx] != ct_mat[:, p01_idx]) | (ct_mat[:, re_idx] != ct_mat[:, p10_idx])
    )
    if ro_mixed.any():
        hi, qi = np.where(ro_mixed)
        qbit_mat[hi, re_idx[qi]] |= S.QF_RO_TRIPLE_MIXED_CT
        qbit_mat[hi, p01_idx[qi]] |= S.QF_RO_TRIPLE_MIXED_CT
        qbit_mat[hi, p10_idx[qi]] |= S.QF_RO_TRIPLE_MIXED_CT

    # Gate hierarchy diagnostic heuristic: cz_gate_error < max(endpoint sx_gate_error)
    cz_keys = [k for k in all_keys if k[0] == "cz_gate_error"]
    if cz_keys:
        cz_pos = np.array([key_pos[k] for k in cz_keys], dtype=np.int32)
        cz_sx_a = np.array([key_pos[("sx_gate_error", k[1], -1)] for k in cz_keys], dtype=np.int32)
        cz_sx_b = np.array([key_pos[("sx_gate_error", k[2], -1)] for k in cz_keys], dtype=np.int32)
        cv = val_mat[:, cz_pos]
        smax = np.fmax(val_mat[:, cz_sx_a], val_mat[:, cz_sx_b])
        gh_viol = np.isfinite(cv) & np.isfinite(smax) & (cv < smax)
        if gh_viol.any():
            hi, ci = np.where(gh_viol)
            hbit_mat[hi, cz_pos[ci]] |= S.HF_GATE_HIER

    # Promote status ok -> warning ONLY for quality warnings (stale, mixed_ct, outage, etc.)
    # NOT for diagnostic heuristics!
    has_qwarn = (qbit_mat & (~S.QF_SEC_TO_NS_FIXED)) != 0
    promote = (status_mat == 0) & has_qwarn
    status_mat[promote] = 1

    # Strict post-condition assertions
    val_flat = val_mat.reshape(N)
    st_flat = status_mat.reshape(N)
    if N > 0:
        assert np.isnan(val_flat[st_flat >= 2]).all(), "Non-null value found on missing/ceiling/ambiguous/invalid row!"
        assert np.isfinite(val_flat[st_flat <= 1]).all(), "Non-finite value found on ok/warning row!"

    # Sanity check for causal policy: ZERO future-observation leakage!
    if policy == "causal" and valid_cal.any():
        hi_v, ji_v = np.where(valid_cal)
        assert (av_mat[hi_v, ji_v] <= ticks_us[hi_v]).all(), "CAUSAL LEAKAGE DETECTED: available_time > snapshot_utc!"

    snap_col = np.repeat(ticks_us, n_keys)
    regime_cut = pd.Timestamp(S.REGIME_CUT_UTC)
    regime_h = np.where(ticks < regime_cut, "pre_2026-05-08", "post_2026-05-08")
    regime_col = np.repeat(regime_h, n_keys)
    miss_flat = miss_mat.reshape(N)

    tbl = pa.table(
        {
            "snapshot_utc": pa.array(snap_col, type=pa.timestamp("us", tz="UTC")),
            "policy": pa.array([policy] * N, type=pa.string()),
            "backend": pa.array([backend] * N, type=pa.string()),
            "property": pa.array(np.tile(k_props, n_h).tolist(), type=pa.string()),
            "scope": pa.array(np.tile(k_scopes, n_h).tolist(), type=pa.string()),
            "qubit_a": pa.array(np.tile(k_qa, n_h), type=pa.int16()),
            "qubit_b": pa.array(np.tile(k_qb, n_h), type=pa.int16()),
            "value": pa.array(val_flat, from_pandas=True, type=pa.float64()),
            "unit": pa.array(np.tile(k_units, n_h).tolist(), type=pa.string()),
            "status": pa.array(STATUS_LUT[st_flat].tolist(), type=pa.string()),
            "ceiling_class": pa.array(ceil_cls_mat.reshape(N).tolist(), type=pa.string()),
            "quality_flags": pa.array(S.decode_bitmask(qbit_mat.reshape(N), S.QUALITY_FLAG_NAMES), type=pa.string()),
            "physics_flags": pa.array(S.decode_bitmask(pbit_mat.reshape(N), S.PHYSICS_FLAG_NAMES), type=pa.string()),
            "heuristic_flags": pa.array(S.decode_bitmask(hbit_mat.reshape(N), S.HEURISTIC_FLAG_NAMES), type=pa.string()),
            "calibrated_time": pa.array(ct_mat.reshape(N), mask=miss_flat, type=pa.timestamp("us", tz="UTC")),
            "first_observed_time": pa.array(fo_mat.reshape(N), mask=miss_flat, type=pa.timestamp("us", tz="UTC")),
            "available_time": pa.array(av_mat.reshape(N), mask=miss_flat, type=pa.timestamp("us", tz="UTC")),
            "age_hours": pa.array(age_mat.reshape(N), from_pandas=True, type=pa.float64()),
            "regime": pa.array(regime_col.tolist(), type=pa.string()),
            "source_revision": pa.array([source_revision] * N, type=pa.string()),
        },
        schema=S.HOURLY_ARROW_SCHEMA,
    )

    stats = {
        "hours": n_h,
        "keys_per_hour": n_keys,
        "rows": N,
        "ok": int((st_flat == 0).sum()),
        "warning": int((st_flat == 1).sum()),
        "ceiling": int((st_flat == 2).sum()),
        "missing": int((st_flat == 3).sum()),
        "ambiguous_unit": int((st_flat == 4).sum()),
        "invalid": int((st_flat == 5).sum()),
        "stale_cells": int(stale_mat.sum()),
        "t2_gt_2t1_cells": int(t_viol.sum()) * 2,
        "ro_triple_mixed_ct_cells": int(ro_mixed.sum()) * 3,
    }
    return tbl, stats


def snapshot(
    events_df: pd.DataFrame,
    backend: str,
    timestamp_utc: str | pd.Timestamp,
    policy: str = "retrospective",
    source_revision: str = "",
) -> pd.DataFrame:
    """Convenience Python API returning a single timestamp snapshot DataFrame."""
    ts = pd.Timestamp(timestamp_utc)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    else:
        ts = ts.tz_convert("UTC")
    tbl, _ = reconstruct_snapshots(
        events_df=events_df,
        backend=backend,
        ticks=pd.DatetimeIndex([ts]),
        policy=policy,
        source_revision=source_revision,
    )
    return tbl.to_pandas()
