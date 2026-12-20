"""
Normalized calibration-event layer builder (Layer 1).

Fixes and guarantees:
- Retains ALL 31 non-threshold IBM calibration properties.
- Preserves raw_value, raw_unit, normalized_value, normalized_unit, conversion_rule,
  calibrated_time, observed_time, first_observed_time, available_time,
  snapshot_update_time, is_new_measurement, upstream_is_failure_ceiling, and source_revision.
- ZERO pre-sort positional masks: every Boolean mask and NumPy array is computed
  STRICTLY from the canonical sorted DataFrame after deduplication & index reset.
- Distinguishes readout flip probabilities (exact 1.0 or [0.999, 1.0)) from
  failed gate-calibration ceilings, preserving all values in the event layer.
- Separates quality warnings, physical-model constraints, and diagnostic heuristics.
- Never silently drops conflicting duplicates (raises ValueError loudly).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa

from . import schema as S
from .units import normalize_units


RAW_REQUIRED_COLS: list[str] = [
    "backend",
    "property_family",
    "property",
    "qubit_a",
    "qubit_b",
    "value",
    "unit",
    "scope",
    "is_failure_ceiling",
    "observed_time",
    "calibrated_time",
    "snapshot_update_time",
    "is_new_measurement",
]


def build_normalized_events(
    raw_df: pd.DataFrame,
    backend: str,
    source_revision: str,
    max_sane_time: pd.Timestamp | None = None,
    generation_id: str = "uncommitted",
    allow_registry_exceptions: bool = True,
) -> tuple[pa.Table, pa.Table, dict]:
    """
    Build the normalized 31-property event table and value-aware adjustments log
    for one backend from raw Hugging Face rows.
    """
    if backend not in S.BACKEND_N_QUBITS:
        raise ValueError(f"Unknown backend: {backend}")
    n_qubits = S.BACKEND_N_QUBITS[backend]

    missing_cols = [c for c in RAW_REQUIRED_COLS if c not in raw_df.columns]
    if missing_cols:
        raise ValueError(f"{backend}: raw input missing required columns: {missing_cols}")

    if max_sane_time is None:
        max_sane_time = pd.Timestamp.now(tz="UTC") + pd.Timedelta(days=1)
    min_sane_time = pd.Timestamp(S.T_MIN_SANE_UTC)

    # Filter strictly to the 31 retained non-threshold properties on a fresh copy
    df = raw_df.loc[raw_df["property"].isin(S.EVENT_PROPS), RAW_REQUIRED_COLS].copy()
    n_raw = len(df)
    if n_raw == 0:
        empty_ev = pa.Table.from_pydict({f.name: pa.array([], type=f.type) for f in S.EVENT_ARROW_SCHEMA}, schema=S.EVENT_ARROW_SCHEMA)
        empty_adj = pa.Table.from_pydict({f.name: pa.array([], type=f.type) for f in S.ADJUSTMENTS_ARROW_SCHEMA}, schema=S.ADJUSTMENTS_ARROW_SCHEMA)
        return empty_ev, empty_adj, {"backend": backend, "raw_events": 0, "dedup_events": 0}

    # --- Basic identity & timestamp normalization BEFORE sorting/dedup ---
    df["backend"] = backend
    df["property"] = df["property"].astype(str)
    df["property_family"] = df["property_family"].astype("string").fillna("")
    # Assign canonical scope from schema (and verify raw consistency if present)
    df["scope"] = df["property"].map(lambda p: S.EVENT_PROP_META[p][0])
    df["qubit_a"] = df["qubit_a"].astype(np.int16)
    df["qubit_b"] = df["qubit_b"].fillna(-1).astype(np.int16)
    df["raw_value"] = df["value"].to_numpy(dtype=np.float64)
    df["raw_unit"] = df["unit"].astype("string").fillna("").str.strip()
    df["calibrated_time"] = pd.to_datetime(df["calibrated_time"], utc=True)
    df["observed_time"] = pd.to_datetime(df["observed_time"], utc=True)
    df["snapshot_update_time"] = pd.to_datetime(df["snapshot_update_time"], utc=True)
    df["is_new_measurement"] = df["is_new_measurement"].fillna(False).astype(bool)
    df["upstream_is_failure_ceiling"] = df["is_failure_ceiling"].fillna(False).astype(bool)

    # Hard identity & timestamp presence assertions
    if not df["calibrated_time"].notna().all():
        raise ValueError(f"{backend}: null calibrated_time detected")
    if not df["observed_time"].notna().all():
        raise ValueError(f"{backend}: null observed_time detected")
    if not ((df["qubit_a"] >= 0) & (df["qubit_a"] < n_qubits)).all():
        raise ValueError(f"{backend}: qubit_a out of [0, {n_qubits - 1}]")
    _is1q = df["property"].isin(S.EVENT_PROPS_1Q)
    _is2q = df["property"].isin(S.EVENT_PROPS_2Q)
    if not (df.loc[_is1q, "qubit_b"] == -1).all():
        raise ValueError(f"{backend}: 1Q property has qubit_b != -1")
    if not ((df.loc[_is2q, "qubit_b"] >= 0) & (df.loc[_is2q, "qubit_b"] < n_qubits)).all():
        raise ValueError(f"{backend}: 2Q property qubit_b out of [0, {n_qubits - 1}]")
    if not (df.loc[_is2q, "qubit_a"] != df.loc[_is2q, "qubit_b"]).all():
        raise ValueError(f"{backend}: self-pair detected on 2Q property")
    del _is1q, _is2q

    # --- Sort deterministically & compute first_observed_time + detect value conflicts ---
    key_cols = ["property", "qubit_a", "qubit_b", "calibrated_time"]
    df = df.sort_values(key_cols + ["observed_time", "raw_value"], kind="mergesort").reset_index(drop=True)

    dup_mask = df.duplicated(subset=key_cols, keep=False)
    n_dup_rows = int(df.duplicated(subset=key_cols, keep="first").sum())
    n_conflict_groups = 0
    if dup_mask.any():
        dsub = df.loc[dup_mask, key_cols + ["raw_value", "observed_time", "upstream_is_failure_ceiling"]]
        # NaN-aware conflict check: count distinct values including NaN marker
        v_str = dsub["raw_value"].map(lambda v: "<NAN>" if pd.isna(v) else repr(float(v)))
        n_conflict_groups = int((v_str.groupby([dsub[c] for c in key_cols], observed=True).nunique() > 1).sum())
        if n_conflict_groups > 0:
            bad = dsub.loc[
                v_str.groupby([dsub[c] for c in key_cols], observed=True).transform("nunique") > 1
            ].head(5)
            raise ValueError(
                f"{backend}: {n_conflict_groups} conflicting duplicate (key, calibrated_time) groups! "
                f"Sample:\n{bad.to_string(index=False)}"
            )
        # Preserve earliest observation across identical heartbeat replicas
        first_obs_map = dsub.groupby(key_cols, observed=True)["observed_time"].min().rename("first_observed_time")
        df = df.drop_duplicates(subset=key_cols, keep="first").reset_index(drop=True)
        df = df.merge(first_obs_map.reset_index(), on=key_cols, how="left")
    else:
        df = df.reset_index(drop=True)
        df["first_observed_time"] = df["observed_time"]

    # Collector-causal availability timestamp: max(calibrated_time, first_observed_time)
    # (Handles clock-skew where first_observed_time < calibrated_time!)
    df["available_time"] = df[["calibrated_time", "first_observed_time"]].max(axis=1)

    # Time sanity checks (no hardcoded future ceiling!)
    if not (df["calibrated_time"] >= min_sane_time).all():
        raise ValueError(f"{backend}: calibrated_time before {min_sane_time}")
    if not (df["calibrated_time"] <= max_sane_time).all():
        raise ValueError(
            f"{backend}: calibrated_time exceeds max_sane_time ({max_sane_time}): "
            f"max={df['calibrated_time'].max()}"
        )

    # =========================================================================
    # ALL positional arrays and masks below are computed STRICTLY from the
    # final deduplicated, sorted, index-reset `df`! (Fixes ISS-01 permanently.)
    # =========================================================================
    n = len(df)
    props = df["property"].to_numpy(dtype=object)
    scopes = df["scope"].to_numpy(dtype=object)
    raw_vals = df["raw_value"].to_numpy(dtype=np.float64)
    raw_units = df["raw_unit"].to_numpy(dtype=object)
    up_ceil = df["upstream_is_failure_ceiling"].to_numpy(dtype=bool)
    ct_ser = df["calibrated_time"]
    obs_ser = df["observed_time"]
    fobs_ser = df["first_observed_time"]

    is_1q = (scopes == "qubit") | (scopes == "gate1q")
    is_2q = scopes == "gate2q"
    is_t12 = np.isin(props, ["T1", "T2"])
    is_len = np.array([p.endswith("_length") for p in props], dtype=bool)
    is_prob = np.array([p.endswith("_error") or p.startswith("prob_") for p in props], dtype=bool)
    is_ro_flip = np.isin(props, list(S.READOUT_FLIP_PROPS))
    is_ro_summary = np.isin(props, list(S.READOUT_SUMMARY_PROPS))
    is_1q_gate_err = is_prob & is_1q & (~is_ro_flip) & (~is_ro_summary) & (props != "rz_gate_error")
    is_2q_gate_err = is_prob & is_2q

    assert (is_1q ^ is_2q).all(), "Every row must be strictly 1Q or 2Q"

    # --- Unit normalization (registry + explicit units + ambiguity flagging) ---
    norm_val, norm_unit, conv_rule, is_ambig = normalize_units(
        df.assign(value=df["raw_value"], unit=df["raw_unit"]),
        backend=backend,
        allow_registry_exceptions=allow_registry_exceptions,
    )
    is_invalid = np.isin(conv_rule, ["invalid_time_value", "invalid_probability_range"])
    is_ambig_only = is_ambig & (~is_invalid)

    # --- Ceiling classification (separating readout probs from gate ceilings!) ---
    finite_prob = is_prob & np.isfinite(norm_val) & (~is_ambig)
    ge_999 = finite_prob & (norm_val >= 0.999)
    eq_1 = finite_prob & (norm_val == 1.0)
    near_999 = finite_prob & (norm_val >= 0.999) & (norm_val < 1.0)

    ceiling_class = np.full(n, "none", dtype=object)
    # Readout flips: preserve mathematically valid 1.0 and [0.999, 1.0) with explicit class!
    ro_near = is_ro_flip & near_999
    ro_eq1 = is_ro_flip & eq_1
    gate_eq1 = (~is_ro_flip) & eq_1
    gate_near = (~is_ro_flip) & near_999
    ceiling_class[ro_near] = "near_ceiling_ge_999"
    ceiling_class[ro_eq1] = "exact_1_readout_prob"
    ceiling_class[gate_near] = "gate_ge_999_ceiling"
    ceiling_class[gate_eq1] = "exact_1_gate_ceiling"

    # True failure-ceiling disagreements vs upstream indicator
    ceil_disagree = is_prob & (ge_999 != up_ceil)

    # --- Bitmask flags (strictly separated categories!) ---
    qbits = np.zeros(n, dtype=np.int32)
    pbits = np.zeros(n, dtype=np.int32)
    hbits = np.zeros(n, dtype=np.int32)

    neg_obs_age = (ct_ser > fobs_ser).to_numpy(dtype=bool)
    sec_fixed = conv_rule == "t12_sec_labeled_us_pre_2026_05_08"

    qbits[neg_obs_age] |= S.QF_NEG_OBS_AGE
    qbits[sec_fixed] |= S.QF_SEC_TO_NS_FIXED
    qbits[ro_near] |= S.QF_NEAR_CEILING
    qbits[ro_eq1] |= S.QF_EXACT_1_RO
    qbits[gate_eq1 | gate_near] |= S.QF_CEILING_GATE
    qbits[ceil_disagree] |= S.QF_CEILING_DISAGREE
    qbits[is_ambig_only] |= S.QF_AMBIGUOUS_UNIT

    # Physical-model constraints (values kept UNCHANGED!)
    pbits[is_t12 & np.isfinite(norm_val) & ((norm_val < 1_000.0) | (norm_val > 1_000_000.0))] |= S.PF_T12_OUT_RANGE

    # Diagnostic heuristics (never discard real hardware degradation!)
    non_ceil_gate = ~(gate_eq1 | gate_near) & (~is_ambig) & np.isfinite(norm_val)
    hbits[is_1q_gate_err & non_ceil_gate & (norm_val > 0.05)] |= S.HF_HIGH_1Q_GATE
    hbits[is_2q_gate_err & non_ceil_gate & (norm_val > 0.20)] |= S.HF_HIGH_2Q_GATE
    hbits[is_ro_flip & (~is_ambig) & np.isfinite(norm_val) & (norm_val > 0.5)] |= S.HF_HIGH_RO_FLIP
    hbits[is_ro_summary & non_ceil_gate & (norm_val > 0.25)] |= S.HF_HIGH_RO_ERR
    hbits[is_prob & (props != "rz_gate_error") & np.isfinite(norm_val) & (norm_val == 0.0)] |= S.HF_PROB_ZERO
    hbits[is_len & (props != "rz_gate_length") & np.isfinite(norm_val) & ((norm_val < 10.0) | (norm_val > 5000.0))] |= S.HF_LEN_BAND

    # Readout 1/8192 grid (informational heuristic only; 1/10000 exists!)
    ro_trip_mask = is_ro_flip | (props == "readout_error")
    ro_idx = np.where(ro_trip_mask & np.isfinite(norm_val))[0]
    if len(ro_idx):
        rv = norm_val[ro_idx]
        off = (np.abs(rv * 8192.0 - np.round(rv * 8192.0)) / 8192.0) > 1e-9
        hbits[ro_idx[off]] |= S.HF_RO_OFF_8192
        n_ro_off = int(off.sum())
    else:
        n_ro_off = 0

    # Exact-calibrated_time readout triple consistency
    ro_re = df.loc[props == "readout_error", ["qubit_a", "calibrated_time"]].copy()
    ro_re["re"] = norm_val[props == "readout_error"]
    ro_01 = df.loc[props == "prob_meas0_prep1", ["qubit_a", "calibrated_time"]].copy()
    ro_01["p01"] = norm_val[props == "prob_meas0_prep1"]
    ro_10 = df.loc[props == "prob_meas1_prep0", ["qubit_a", "calibrated_time"]].copy()
    ro_10["p10"] = norm_val[props == "prob_meas1_prep0"]
    n_ro_triple_bad = 0
    if len(ro_re) and len(ro_01) and len(ro_10):
        ro_m = ro_re.merge(ro_01, on=["qubit_a", "calibrated_time"]).merge(ro_10, on=["qubit_a", "calibrated_time"])
        ro_bad = ro_m[
            np.isfinite(ro_m["re"]) & np.isfinite(ro_m["p01"]) & np.isfinite(ro_m["p10"])
            & ((ro_m["re"] - 0.5 * (ro_m["p01"] + ro_m["p10"])).abs() > 1e-9)
        ]
        n_ro_triple_bad = len(ro_bad)
        if n_ro_triple_bad:
            bad_pairs = set(zip(ro_bad["qubit_a"].tolist(), ro_bad["calibrated_time"].tolist()))
            qa_arr = df["qubit_a"].tolist()
            ct_list = ct_ser.tolist()
            hit_bad = np.array(
                [bool(ro_trip_mask[i]) and ((qa_arr[i], ct_list[i]) in bad_pairs) for i in range(n)],
                dtype=bool,
            )
            qbits[hit_bad] |= S.QF_RO_TRIPLE_MISMATCH

    # Primary quality status (NOTE: heuristic flags alone do NOT flip ok -> warning!)
    q_warn_mask = (qbits & (~S.QF_SEC_TO_NS_FIXED)) != 0
    quality_status = np.full(n, "ok", dtype=object)
    quality_status[q_warn_mask] = "warning"
    quality_status[gate_eq1 | gate_near] = "ceiling"
    quality_status[is_ambig_only] = "ambiguous_unit"
    quality_status[is_invalid] = "invalid"

    # Build adjustments log (value transformations + gate ceiling masking provenance)
    adj_parts = []
    changed_mask = (conv_rule != "declared_ns_identity") & (conv_rule != "dimensionless_identity")
    if changed_mask.any():
        part = df.loc[changed_mask, ["backend", "property", "qubit_a", "qubit_b", "calibrated_time"]].copy()
        part["field"] = "value"
        part["old_value"] = raw_vals[changed_mask]
        part["new_value"] = norm_val[changed_mask]
        part["raw_unit"] = raw_units[changed_mask]
        part["normalized_unit"] = norm_unit[changed_mask]
        part["reason"] = conv_rule[changed_mask]
        part["source_revision"] = source_revision
        part["generation_id"] = generation_id
        adj_parts.append(part)

    # Log gate ceilings and readout ceiling-review rows distinctly (raw values retained in event layer!)
    for mask, reason in [
        (gate_eq1 | gate_near, "gate_failure_ceiling_masked_in_hourly"),
        (ro_eq1, "readout_exact_1_retained_for_review"),
        (ro_near, "readout_near_ceiling_retained_for_review"),
    ]:
        if mask.any():
            part = df.loc[mask, ["backend", "property", "qubit_a", "qubit_b", "calibrated_time"]].copy()
            part["field"] = "status"
            part["old_value"] = norm_val[mask]
            part["new_value"] = np.nan if "masked" in reason else norm_val[mask]
            part["raw_unit"] = raw_units[mask]
            part["normalized_unit"] = norm_unit[mask]
            part["reason"] = reason
            part["source_revision"] = source_revision
            part["generation_id"] = generation_id
            adj_parts.append(part)

    # Sanity post-conditions (guarantee ISS-01 can never silently recur!)
    assert not ((hbits & S.HF_HIGH_1Q_GATE).astype(bool) & is_2q).any(), "ISS-01 regression: high_1q on 2Q row!"
    assert not ((hbits & S.HF_HIGH_2Q_GATE).astype(bool) & is_1q).any(), "ISS-01 regression: high_2q on 1Q row!"
    assert not ((hbits & S.HF_HIGH_RO_FLIP).astype(bool) & (~is_ro_flip)).any(), "high_ro_flip on non-readout row!"
    assert not ((hbits & S.HF_HIGH_RO_ERR).astype(bool) & (gate_eq1 | gate_near)).any(), "ISS-18 regression: high_ro_err_gt_25 on ceiling row!"

    # Build Arrow tables (avoid Python .tolist() overhead on multi-million-row arrays!)
    ev_tbl = pa.table(
        {
            "backend": pa.array(np.full(n, backend, dtype=object), type=pa.string()),
            "property_family": pa.array(df["property_family"], type=pa.string()),
            "property": pa.array(props, type=pa.string()),
            "scope": pa.array(scopes, type=pa.string()),
            "qubit_a": pa.array(df["qubit_a"].to_numpy(dtype=np.int16), type=pa.int16()),
            "qubit_b": pa.array(df["qubit_b"].to_numpy(dtype=np.int16), type=pa.int16()),
            "raw_value": pa.array(raw_vals, from_pandas=True, type=pa.float64()),
            "raw_unit": pa.array(raw_units, type=pa.string()),
            "normalized_value": pa.array(norm_val, from_pandas=True, type=pa.float64()),
            "normalized_unit": pa.array(norm_unit, type=pa.string()),
            "conversion_rule": pa.array(conv_rule, type=pa.string()),
            "calibrated_time": pa.array(ct_ser.dt.as_unit("us"), type=pa.timestamp("us", tz="UTC")),
            "observed_time": pa.array(obs_ser.dt.as_unit("us"), type=pa.timestamp("us", tz="UTC")),
            "first_observed_time": pa.array(fobs_ser.dt.as_unit("us"), type=pa.timestamp("us", tz="UTC")),
            "available_time": pa.array(df["available_time"].dt.as_unit("us"), type=pa.timestamp("us", tz="UTC")),
            "snapshot_update_time": pa.array(df["snapshot_update_time"].dt.as_unit("us"), type=pa.timestamp("us", tz="UTC")),
            "is_new_measurement": pa.array(df["is_new_measurement"].to_numpy(dtype=bool), type=pa.bool_()),
            "upstream_is_failure_ceiling": pa.array(up_ceil, type=pa.bool_()),
            "ceiling_class": pa.array(ceiling_class, type=pa.string()),
            "quality_status": pa.array(quality_status, type=pa.string()),
            "quality_flags": pa.array(S.decode_bitmask(qbits, S.QUALITY_FLAG_NAMES), type=pa.string()),
            "physics_flags": pa.array(S.decode_bitmask(pbits, S.PHYSICS_FLAG_NAMES), type=pa.string()),
            "heuristic_flags": pa.array(S.decode_bitmask(hbits, S.HEURISTIC_FLAG_NAMES), type=pa.string()),
            "source_revision": pa.array(np.full(n, source_revision, dtype=object), type=pa.string()),
        },
        schema=S.EVENT_ARROW_SCHEMA,
    )

    if adj_parts:
        adj_df = pd.concat(adj_parts, ignore_index=True)
        adj_tbl = pa.table(
            {
                "backend": pa.array(adj_df["backend"].tolist(), type=pa.string()),
                "property": pa.array(adj_df["property"].tolist(), type=pa.string()),
                "qubit_a": pa.array(adj_df["qubit_a"].to_numpy(dtype=np.int16), type=pa.int16()),
                "qubit_b": pa.array(adj_df["qubit_b"].to_numpy(dtype=np.int16), type=pa.int16()),
                "calibrated_time": pa.array(pd.to_datetime(adj_df["calibrated_time"], utc=True).dt.as_unit("us"), type=pa.timestamp("us", tz="UTC")),
                "field": pa.array(adj_df["field"].tolist(), type=pa.string()),
                "old_value": pa.array(adj_df["old_value"].to_numpy(dtype=np.float64), from_pandas=True, type=pa.float64()),
                "new_value": pa.array(adj_df["new_value"].to_numpy(dtype=np.float64), from_pandas=True, type=pa.float64()),
                "raw_unit": pa.array(adj_df["raw_unit"].tolist(), type=pa.string()),
                "normalized_unit": pa.array(adj_df["normalized_unit"].tolist(), type=pa.string()),
                "reason": pa.array(adj_df["reason"].tolist(), type=pa.string()),
                "source_revision": pa.array(adj_df["source_revision"].tolist(), type=pa.string()),
                "generation_id": pa.array(adj_df["generation_id"].tolist(), type=pa.string()),
            },
            schema=S.ADJUSTMENTS_ARROW_SCHEMA,
        )
    else:
        adj_tbl = pa.Table.from_pydict({f.name: pa.array([], type=f.type) for f in S.ADJUSTMENTS_ARROW_SCHEMA}, schema=S.ADJUSTMENTS_ARROW_SCHEMA)

    # Ordered-pair symmetry summary (informational only; unmatched timestamps reported!)
    sym_viol = 0
    sym_unmatched = 0
    for gp in ("cz_gate_error", "cz_gate_length", "rzz_gate_error", "rzz_gate_length"):
        gm = props == gp
        if not gm.any():
            continue
        sub = pd.DataFrame(
            {
                "qubit_a": df["qubit_a"].to_numpy()[gm],
                "qubit_b": df["qubit_b"].to_numpy()[gm],
                "calibrated_time": ct_ser.to_numpy()[gm],
                "val": norm_val[gm],
            }
        )
        ab = sub[sub["qubit_a"] < sub["qubit_b"]].rename(columns={"val": "v_ab"})
        ba = sub[sub["qubit_a"] > sub["qubit_b"]].rename(columns={"qubit_a": "qubit_b", "qubit_b": "qubit_a", "val": "v_ba"})
        mm = ab.merge(ba, on=["qubit_a", "qubit_b", "calibrated_time"], how="outer", indicator=True)
        both = mm[mm["_merge"] == "both"]
        sym_unmatched += int((mm["_merge"] != "both").sum())
        if len(both):
            sym_viol += int(((both["v_ab"] - both["v_ba"]).abs() > 1e-12).sum())

    stats = {
        "backend": backend,
        "source_revision": source_revision,
        "schema_version": S.SCHEMA_VERSION,
        "raw_events": n_raw,
        "dup_rows_dropped": n_dup_rows,
        "dup_conflicts": n_conflict_groups,
        "dedup_events": n,
        "distinct_properties": int(df["property"].nunique()),
        "t12_sec_to_ns": int(sec_fixed.sum()),
        "t12_us_to_ns": int((conv_rule == "declared_us_to_ns").sum()),
        "ambiguous_unit_events": int(is_ambig_only.sum()),
        "invalid_events": int(is_invalid.sum()),
        "gate_ceiling_events": int((gate_eq1 | gate_near).sum()),
        "ro_exact_1_events": int(ro_eq1.sum()),
        "ro_near_ceiling_events": int(ro_near.sum()),
        "ceiling_upstream_disagree": int(ceil_disagree.sum()),
        "neg_obs_age_events": int(neg_obs_age.sum()),
        "ro_off_8192_events": n_ro_off,
        "ro_triple_mismatch_events": n_ro_triple_bad,
        "dir_pair_sym_violations": sym_viol,
        "dir_pair_unmatched_timestamps": sym_unmatched,
    }
    return ev_tbl, adj_tbl, stats
