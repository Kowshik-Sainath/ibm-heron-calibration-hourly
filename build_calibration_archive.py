"""
Build the fixed-schema, 1-hour snapshot Parquet archive for all 4 IBM Heron backends
from Hugging Face dataset `phanerozoic/qiskit-calibration-drift`.

Layout:
    calibration_data/
      <backend>/<backend>_YYYY-MM.parquet   (1 Parquet per month x backend; 40 files total)
      adjustments.parquet                   (row-level audit log of EVERY value change)
      validation_manifest.csv               (per-month counts, flags, reconciliation, SHA-256)

Standard units across ALL backends and ALL months:
    - All times & lengths (T1, T2, *_length): nanoseconds ("ns")
    - All errors & probabilities:             dimensionless fraction [0, 1] ("fraction")
Missing entries and masked failure ceilings (>= 0.999):
    - `value` is left null (blank)
    - `status` is set to "missing" or "ceiling" respectively
    - Original ceiling values are preserved in raw Parquet and logged in adjustments.parquet
"""

from __future__ import annotations

import hashlib
import os
import time
from collections import defaultdict

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

RAW_PARQUET = r"C:\Users\reddy\.gemini\antigravity\brain\1d202d8d-c4e8-4d62-85cd-e27c8d90e0c5\scratch\train-00000-of-00001.parquet"
OUT_ROOT = r"C:\Users\reddy\Desktop\Quantum\calibration_data"
DATASET_REVISION = "44955b8831e2bc1765f0dbfe38c40aabccc198c5"

# Fixed 19 canonical properties matching the 21-column IBM CSV schema
# (excludes raw discriminator thresholds, duplicate measure lengths, reset lengths, rz_length)
PROP_META: dict[str, tuple[str, str]] = {
    "T1": ("qubit", "ns"),
    "T2": ("qubit", "ns"),
    "readout_error": ("qubit", "fraction"),
    "init_error": ("qubit", "fraction"),
    "prob_meas0_prep1": ("qubit", "fraction"),
    "prob_meas1_prep0": ("qubit", "fraction"),
    "readout_length": ("qubit", "ns"),
    "id_gate_error": ("gate1q", "fraction"),
    "sx_gate_length": ("gate1q", "ns"),
    "rx_gate_error": ("gate1q", "fraction"),
    "rz_gate_error": ("gate1q", "fraction"),
    "sx_gate_error": ("gate1q", "fraction"),
    "x_gate_error": ("gate1q", "fraction"),
    "xslow_gate_error": ("gate1q", "fraction"),
    "cz_gate_length": ("gate2q", "ns"),
    "cz_gate_error": ("gate2q", "fraction"),
    "rzz_gate_error": ("gate2q", "fraction"),
    "measure_gate_error": ("gate1q", "fraction"),
    "measure_2_gate_error": ("gate1q", "fraction"),
}
SCHEMA_PROPS = sorted(PROP_META.keys())
PROPS_1Q = [p for p, (sc, _) in PROP_META.items() if sc in ("qubit", "gate1q")]
PROPS_2Q = [p for p, (sc, _) in PROP_META.items() if sc == "gate2q"]

BACKEND_N_QUBITS = {
    "ibm_fez": 156,
    "ibm_kingston": 156,
    "ibm_marrakesh": 156,
    "ibm_torino": 133,
}

# Staleness thresholds (hours) grounded in post-2026-05-08 cadence
STALE_HOURS = {
    "T1": 96.0, "T2": 96.0,
    "readout_error": 24.0, "prob_meas0_prep1": 24.0, "prob_meas1_prep0": 24.0,
    "measure_gate_error": 24.0, "init_error": 24.0,
    "cz_gate_error": 48.0, "sx_gate_error": 48.0, "rzz_gate_error": 48.0,
    "id_gate_error": 72.0, "x_gate_error": 72.0, "rx_gate_error": 72.0,
    "xslow_gate_error": 96.0, "measure_2_gate_error": 72.0,
}

T_REGIME_CUT = pd.Timestamp("2026-05-08 00:00:00+00:00")
T_OUTAGE_START = pd.Timestamp("2026-11-13 00:00:00+00:00")
T_OUTAGE_END = pd.Timestamp("2026-11-18 23:59:59+00:00")
T_MIN_SANE = pd.Timestamp("2020-01-01 00:00:00+00:00")
T_MAX_SANE = pd.Timestamp("2026-12-20 00:00:00+00:00")

# Strict fixed Arrow schema for every monthly Parquet file
SNAPSHOT_ARROW_SCHEMA = pa.schema([
    ("snapshot_utc", pa.timestamp("s", tz="UTC")),
    ("backend", pa.string()),
    ("property", pa.string()),
    ("scope", pa.string()),
    ("qubit_a", pa.int16()),
    ("qubit_b", pa.int16()),
    ("value", pa.float64()),
    ("unit", pa.string()),
    ("status", pa.string()),
    ("flags", pa.string()),
    ("calibrated_time", pa.timestamp("us", tz="UTC")),
    ("age_hours", pa.float32()),
    ("regime", pa.string()),
])


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def build_canonical_keys(df: pd.DataFrame, n_qubits: int) -> list[tuple[str, int, int]]:
    """
    Build the full fixed key set for a backend:
      - All 16 single-qubit properties x [0..n_qubits-1]
      - All 3 two-qubit properties x all observed directed coupling-map edges
    """
    keys: list[tuple[str, int, int]] = []
    for p in sorted(PROPS_1Q):
        for q in range(n_qubits):
            keys.append((p, q, -1))
    # Real directed coupling-map edges observed in cz_gate_error (verified heavy-hex)
    cz_sub = df[df["property"] == "cz_gate_error"][["qubit_a", "qubit_b"]].drop_duplicates()
    edges = sorted(zip(cz_sub["qubit_a"].astype(int).tolist(), cz_sub["qubit_b"].astype(int).tolist()))
    for p in sorted(PROPS_2Q):
        for a, b in edges:
            keys.append((p, a, b))
    return keys


def compute_event_flags_and_adjustments(
    df: pd.DataFrame, backend: str
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int]]:
    """
    Apply ALL unit/format, physical, identity, time, and statistical outlier checks
    at the event level. Never silently drop or fill; log EVERY value modification
    to adjustments_df.
    """
    n_qubits = BACKEND_N_QUBITS[backend]
    n_raw = len(df)
    counts: dict[str, int] = {"raw_events": n_raw}

    # --- Strict parsing & type checks ---
    vals_raw = df["value"].to_numpy(dtype=np.float64)
    assert np.isfinite(vals_raw).all(), f"{backend}: non-finite values found in raw value!"
    assert df["calibrated_time"].notna().all(), f"{backend}: null calibrated_time!"
    assert df["observed_time"].notna().all(), f"{backend}: null observed_time!"

    # --- Identity checks ---
    df["qubit_b"] = df["qubit_b"].fillna(-1).astype(np.int16)
    df["qubit_a"] = df["qubit_a"].astype(np.int16)
    assert ((df["qubit_a"] >= 0) & (df["qubit_a"] < n_qubits)).all(), f"{backend}: qubit_a out of range!"
    is_1q_row = df["property"].isin(PROPS_1Q)
    assert (df.loc[is_1q_row, "qubit_b"] == -1).all(), f"{backend}: 1Q property has qubit_b != -1!"
    is_2q_row = df["property"].isin(PROPS_2Q)
    assert ((df.loc[is_2q_row, "qubit_b"] >= 0) & (df.loc[is_2q_row, "qubit_b"] < n_qubits)).all(), f"{backend}: qubit_b out of range!"
    assert (df.loc[is_2q_row, "qubit_a"] != df.loc[is_2q_row, "qubit_b"]).all(), f"{backend}: self-pair detected!"

    # --- Duplicate & conflict check on (backend, property, qubit_a, qubit_b, calibrated_time) ---
    key_cols = ["property", "qubit_a", "qubit_b", "calibrated_time"]
    dup_mask = df.duplicated(subset=key_cols, keep="first")
    n_dup = int(dup_mask.sum())
    n_conflict = 0
    if n_dup > 0:
        dsub = df[df.duplicated(subset=key_cols, keep=False)]
        n_conflict = int((dsub.groupby(key_cols, observed=True)["value"].nunique() > 1).sum())
    assert n_conflict == 0, f"{backend}: {n_conflict} conflicting duplicate (key, calibrated_time) groups!"
    df = df.sort_values(key_cols + ["observed_time"], kind="mergesort").drop_duplicates(subset=key_cols, keep="first").reset_index(drop=True)
    counts["dup_dropped"] = n_dup
    counts["dup_conflicts"] = n_conflict
    counts["dedup_events"] = len(df)

    # --- Time sanity checks ---
    assert (df["calibrated_time"] >= T_MIN_SANE).all(), f"{backend}: calibrated_time < 2020!"
    assert (df["calibrated_time"] <= T_MAX_SANE).all(), f"{backend}: calibrated_time in future!"
    neg_obs_age = (df["calibrated_time"] > df["observed_time"]).to_numpy()
    counts["neg_obs_age_events"] = int(neg_obs_age.sum())

    # --- Unit conversion to STANDARD NANOSECONDS (ns) + adjustments audit log ---
    adj_parts = []
    props = df["property"].to_numpy()
    is_t12 = np.isin(props, ["T1", "T2"])
    is_len = np.array([p.endswith("_length") for p in props], dtype=bool)
    is_err = np.array([p.endswith("_error") or p.startswith("prob_") for p in props], dtype=bool)

    old_vals = df["value"].to_numpy(dtype=np.float64).copy()
    new_vals = old_vals.copy()

    # T1/T2 seconds (< 0.01) -> ns (* 1e9); T1/T2 microseconds (>= 0.01) -> ns (* 1e3)
    sec_to_ns = is_t12 & (old_vals < 0.01)
    us_to_ns = is_t12 & (~sec_to_ns)
    new_vals[sec_to_ns] = old_vals[sec_to_ns] * 1e9
    new_vals[us_to_ns] = old_vals[us_to_ns] * 1e3

    counts["t12_sec_to_ns"] = int(sec_to_ns.sum())
    counts["t12_us_to_ns"] = int(us_to_ns.sum())

    for mask, reason in [(sec_to_ns, "t12_sec_to_ns_rescaled"), (us_to_ns, "t12_us_to_ns_converted")]:
        if mask.any():
            part = df.loc[mask, ["backend", "property", "qubit_a", "qubit_b", "calibrated_time"]].copy()
            part["field"] = "value"
            part["old_value"] = old_vals[mask]
            part["new_value"] = new_vals[mask]
            part["reason"] = reason
            adj_parts.append(part)

    df["value"] = new_vals
    df["unit"] = np.where(is_t12 | is_len, "ns", "fraction")

    # Sanity range checks after conversion
    assert (df.loc[is_err, "value"] >= 0.0).all() and (df.loc[is_err, "value"] <= 1.0).all(), f"{backend}: error/prob out of [0,1]!"
    assert (df.loc[is_len, "value"] >= 0.0).all(), f"{backend}: negative length!"
    assert (df.loc[is_t12, "value"] > 0.0).all(), f"{backend}: non-positive T1/T2!"

    # --- Failure ceiling detection (mask to null in snapshots, log original in adjustments.parquet) ---
    is_ceil = is_err & (new_vals >= 0.999)
    counts["ceiling_events"] = int(is_ceil.sum())
    if is_ceil.any():
        part = df.loc[is_ceil, ["backend", "property", "qubit_a", "qubit_b", "calibrated_time"]].copy()
        part["field"] = "value"
        part["old_value"] = new_vals[is_ceil]
        part["new_value"] = np.nan
        part["reason"] = "failure_ceiling_masked"
        adj_parts.append(part)
    df["is_ceiling"] = is_ceil

    # --- Ordered-pair symmetry check (a,b) vs (b,a) at matching calibrated_time ---
    sym_viol = 0
    for gp in ["cz_gate_error", "cz_gate_length", "rzz_gate_error"]:
        sub = df[df["property"] == gp][["qubit_a", "qubit_b", "calibrated_time", "value"]]
        if len(sub) == 0:
            continue
        ab = sub[sub["qubit_a"] < sub["qubit_b"]].rename(columns={"value": "v_ab"})
        ba = sub[sub["qubit_a"] > sub["qubit_b"]].rename(columns={"qubit_a": "qubit_b", "qubit_b": "qubit_a", "value": "v_ba"})
        m = ab.merge(ba, on=["qubit_a", "qubit_b", "calibrated_time"], how="inner")
        if len(m):
            sym_viol += int(((m["v_ab"] - m["v_ba"]).abs() > 1e-12).sum())
    counts["dir_pair_sym_violations"] = sym_viol

    # --- Event-level review flags (bitwise integer for speed!) ---
    # Bits:
    F_HIGH_1Q     = 1 << 0   # 1Q error > 0.05 (non-ceiling)
    F_HIGH_2Q     = 1 << 1   # 2Q error > 0.20 (non-ceiling)
    F_LEN_BAND    = 1 << 2   # length outside [10, 5000] ns
    F_RO_OFFGRID  = 1 << 3   # readout off 1/8192 grid
    F_T12_RANGE   = 1 << 4   # T1/T2 < 1000 ns (1 us) or > 1,000,000 ns (1 ms)
    F_PFLIP_GT05  = 1 << 5   # p01 or p10 > 0.5 (non-ceiling)
    F_PROB_ZERO   = 1 << 6   # non-rz error/prob == 0.0
    F_RO_TRIPLE   = 1 << 7   # readout_error != (p01+p10)/2 at exact calibrated_time
    F_NEG_OBS_AGE = 1 << 8   # calibrated_time > observed_time
    F_LEN_CHANGED = 1 << 9   # gate/readout length != backend modal length on that key
    F_OUTLIER_Z   = 1 << 10  # |robust log z-score| > 5 vs key median/MAD
    F_SEC_FIXED   = 1 << 11  # was stored in seconds, fixed to ns (info flag)

    fbits = np.zeros(len(df), dtype=np.int32)
    fbits[neg_obs_age] |= F_NEG_OBS_AGE
    fbits[sec_to_ns] |= F_SEC_FIXED

    # High error review flags (exclude ceilings since ceilings have status="ceiling")
    is_1q_err = is_err & is_1q_row.to_numpy() & (~is_ceil)
    is_2q_err = is_err & is_2q_row.to_numpy() & (~is_ceil)
    is_ro_err = np.isin(props, ["readout_error", "measure_gate_error", "measure_2_gate_error"])
    fbits[is_1q_err & (~is_ro_err) & (new_vals > 0.05)] |= F_HIGH_1Q
    fbits[is_2q_err & (new_vals > 0.20)] |= F_HIGH_2Q
    fbits[np.isin(props, ["prob_meas0_prep1", "prob_meas1_prep0"]) & (~is_ceil) & (new_vals > 0.5)] |= F_PFLIP_GT05
    fbits[is_err & (props != "rz_gate_error") & (new_vals == 0.0)] |= F_PROB_ZERO

    # Length plausibility & constant-field check
    fbits[is_len & ((new_vals < 10.0) | (new_vals > 5000.0))] |= F_LEN_BAND
    if is_len.any():
        lsub = df.loc[is_len, ["property", "qubit_a", "qubit_b", "value"]]
        modes = lsub.groupby(["property", "qubit_a", "qubit_b"], observed=True)["value"].agg(lambda s: s.mode().iloc[0])
        m_vals = lsub.set_index(["property", "qubit_a", "qubit_b"]).index.map(modes).to_numpy()
        changed = lsub["value"].to_numpy() != m_vals
        l_idx = np.where(is_len)[0]
        fbits[l_idx[changed]] |= F_LEN_CHANGED

    # T1/T2 sanity range: [1,000 ns, 1,000,000 ns] = [1 us, 1 ms]
    fbits[is_t12 & ((new_vals < 1_000.0) | (new_vals > 1_000_000.0))] |= F_T12_RANGE

    # Readout 1/8192 grid check
    is_ro_trip = np.isin(props, ["readout_error", "prob_meas0_prep1", "prob_meas1_prep0"])
    ro_idx = np.where(is_ro_trip)[0]
    if len(ro_idx):
        rv = new_vals[ro_idx]
        off = (np.abs(rv * 8192.0 - np.round(rv * 8192.0)) / 8192.0) > 1e-9
        fbits[ro_idx[off]] |= F_RO_OFFGRID
        counts["ro_off_8192_events"] = int(off.sum())
    else:
        counts["ro_off_8192_events"] = 0

    # Readout triple consistency at exact calibrated_time
    ro_re = df[df["property"] == "readout_error"][["qubit_a", "calibrated_time", "value"]].rename(columns={"value": "re"})
    ro_01 = df[df["property"] == "prob_meas0_prep1"][["qubit_a", "calibrated_time", "value"]].rename(columns={"value": "p01"})
    ro_10 = df[df["property"] == "prob_meas1_prep0"][["qubit_a", "calibrated_time", "value"]].rename(columns={"value": "p10"})
    ro_m = ro_re.merge(ro_01, on=["qubit_a", "calibrated_time"]).merge(ro_10, on=["qubit_a", "calibrated_time"])
    ro_bad = ro_m[(ro_m["re"] - 0.5 * (ro_m["p01"] + ro_m["p10"])).abs() > 1e-9]
    counts["ro_triple_mismatch_events"] = len(ro_bad)
    if len(ro_bad):
        bad_keys = set(zip(ro_bad["qubit_a"], ro_bad["calibrated_time"]))
        hit = np.array([
            (p in ("readout_error", "prob_meas0_prep1", "prob_meas1_prep0")) and ((q, ct) in bad_keys)
            for p, q, ct in zip(props, df["qubit_a"], df["calibrated_time"])
        ], dtype=bool)
        fbits[hit] |= F_RO_TRIPLE

    # Robust log-scale per-key MAD z-score outlier check (|z| > 5) on core drift series
    outlier_props = {"T1", "T2", "cz_gate_error", "sx_gate_error", "readout_error"}
    omask = np.isin(props, list(outlier_props)) & (~is_ceil) & (new_vals > 0.0)
    if omask.any():
        osub = df.loc[omask, ["property", "qubit_a", "qubit_b", "value"]].copy()
        osub["lv"] = np.log10(osub["value"])
        grp = osub.groupby(["property", "qubit_a", "qubit_b"], observed=True)["lv"]
        med = grp.transform("median")
        mad = (osub["lv"] - med).abs().groupby([osub["property"], osub["qubit_a"], osub["qubit_b"]], observed=True).transform("median")
        valid_mad = mad > 1e-9
        rz = np.zeros(len(osub), dtype=np.float64)
        rz[valid_mad] = 0.67448975 * np.abs(osub.loc[valid_mad, "lv"] - med[valid_mad]) / mad[valid_mad]
        o_idx = np.where(omask)[0]
        fbits[o_idx[rz > 5.0]] |= F_OUTLIER_Z
        counts["outlier_mad_z5_events"] = int((rz > 5.0).sum())
    else:
        counts["outlier_mad_z5_events"] = 0

    df["fbits"] = fbits
    adj_df = pd.concat(adj_parts, ignore_index=True) if adj_parts else pd.DataFrame(
        columns=["backend", "property", "qubit_a", "qubit_b", "calibrated_time", "field", "old_value", "new_value", "reason"]
    )
    return df, adj_df, counts


FLAG_NAMES = [
    (1 << 0, "high_err_1q"),
    (1 << 1, "high_err_2q"),
    (1 << 2, "len_band"),
    (1 << 3, "ro_off_8192_grid"),
    (1 << 4, "t12_out_of_range"),
    (1 << 5, "p_flip_gt_05"),
    (1 << 6, "prob_zero"),
    (1 << 7, "ro_triple_mismatch"),
    (1 << 8, "neg_obs_age"),
    (1 << 9, "len_changed"),
    (1 << 10, "outlier_mad_z"),
    (1 << 11, "sec_to_ns_fixed"),
    (1 << 12, "stale"),
    (1 << 13, "t2_gt_2t1"),
    (1 << 14, "outage_nov2026"),
    (1 << 15, "gate_hierarchy"),
]
WARN_MASK = ~((1 << 11))  # sec_to_ns_fixed is informational (already corrected to ns!)


def decode_flags_cached(codes: np.ndarray) -> list[str]:
    cache: dict[int, str] = {0: ""}
    out = []
    for c in codes.tolist():
        s = cache.get(c)
        if s is None:
            s = "|".join(name for bit, name in FLAG_NAMES if c & bit)
            cache[c] = s
        out.append(s)
    return out


def build_backend_archive(backend: str) -> tuple[pd.DataFrame, list[dict]]:
    t0 = time.time()
    n_qubits = BACKEND_N_QUBITS[backend]
    b_dir = os.path.join(OUT_ROOT, backend)
    os.makedirs(b_dir, exist_ok=True)

    cols = ["backend", "property", "qubit_a", "qubit_b", "value", "observed_time", "calibrated_time"]
    dataset = ds.dataset(RAW_PARQUET, format="parquet")
    flt = (ds.field("backend") == backend) & ds.field("property").isin(SCHEMA_PROPS)
    raw = dataset.to_table(columns=cols, filter=flt).to_pandas()
    print(f"\n[{backend}] Loaded {len(raw):,d} rows in {time.time()-t0:.1f}s")

    df, adj_df, ev_counts = compute_event_flags_and_adjustments(raw, backend)
    del raw
    print(f"[{backend}] Cleaned & checked: {ev_counts}")

    # Build full fixed key list & hourly grid spanning observed_time min..max (rounded to full hours)
    all_keys = build_canonical_keys(df, n_qubits)
    n_keys = len(all_keys)
    t_start = df["observed_time"].min().floor("h")
    t_end = df["observed_time"].max().floor("h")
    all_ticks = pd.date_range(t_start, t_end, freq="1h", tz="UTC")
    all_ticks_s = all_ticks.as_unit("s")
    months = sorted(all_ticks.strftime("%Y-%m").unique().tolist())

    # Pre-group events by (property, qubit_a, qubit_b) -> sorted numpy arrays
    df = df.sort_values("calibrated_time", kind="mergesort")
    key_arrays: dict[tuple[str, int, int], tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]] = {}
    for k, grp in df.groupby(["property", "qubit_a", "qubit_b"], observed=True):
        key_arrays[k] = (
            grp["calibrated_time"].to_numpy(dtype="datetime64[us]").view(np.int64),
            grp["value"].to_numpy(dtype=np.float64),
            grp["is_ceiling"].to_numpy(dtype=bool),
            grp["fbits"].to_numpy(dtype=np.int32),
        )
    del df

    # Precompute key metadata arrays
    k_props = np.array([k[0] for k in all_keys], dtype=object)
    k_scopes = np.array([PROP_META[k[0]][0] for k in all_keys], dtype=object)
    k_units = np.array([PROP_META[k[0]][1] for k in all_keys], dtype=object)
    k_qa = np.array([k[1] for k in all_keys], dtype=np.int16)
    k_qb = np.array([k[2] for k in all_keys], dtype=np.int16)
    k_stale_h = np.array([STALE_HOURS.get(k[0], 96.0) for k in all_keys], dtype=np.float32)

    # Index positions of T1 and T2 (for vectorized T2 > 2*T1 check per hour!)
    key_pos = {k: i for i, k in enumerate(all_keys)}
    t1_idx = np.array([key_pos[("T1", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    t2_idx = np.array([key_pos[("T2", q, -1)] for q in range(n_qubits)], dtype=np.int32)
    # Index positions for 2Q cz_gate_error vs endpoint sx_gate_error hierarchy check
    cz_keys = [k for k in all_keys if k[0] == "cz_gate_error"]
    cz_pos = np.array([key_pos[k] for k in cz_keys], dtype=np.int32)
    cz_sx_a = np.array([key_pos[("sx_gate_error", k[1], -1)] for k in cz_keys], dtype=np.int32)
    cz_sx_b = np.array([key_pos[("sx_gate_error", k[2], -1)] for k in cz_keys], dtype=np.int32)

    F_STALE = 1 << 12
    F_T2_GT_2T1 = 1 << 13
    F_OUTAGE = 1 << 14
    F_GATE_HIER = 1 << 15

    manifest_rows = []
    for ym in months:
        tm = time.time()
        m_mask = (all_ticks.strftime("%Y-%m") == ym)
        m_ticks = all_ticks[m_mask]
        m_ticks_s = all_ticks_s[m_mask]
        n_h = len(m_ticks)
        m_us = m_ticks.to_numpy(dtype="datetime64[us]").view(np.int64)
        N = n_h * n_keys

        # Allocate compact matrices [n_h, n_keys]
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
            # Keep value null for ceiling entries as well (original saved in raw + adjustments.parquet)
            v_sel = v_arr[ih]
            v_sel[c_arr[ih]] = np.nan
            val_mat[hit, j] = v_sel

        # Age in hours (vectorized safely without int64 overflow on missing rows)
        age_mat = np.full((n_h, n_keys), np.nan, dtype=np.float32)
        valid_cal = ~miss_mat
        if valid_cal.any():
            hi_v, ji_v = np.where(valid_cal)
            age_mat[hi_v, ji_v] = ((m_us[hi_v] - cal_mat[hi_v, ji_v]) / 3.6e9).astype(np.float32)

        # Stale flag
        stale_mat = valid_cal & (age_mat > k_stale_h[None, :])
        fbit_mat[stale_mat] |= F_STALE

        # Outage flag (2026-11-13 .. 2026-11-18)
        outage_h = (m_ticks >= T_OUTAGE_START) & (m_ticks <= T_OUTAGE_END)
        if outage_h.any():
            fbit_mat[outage_h, :] |= F_OUTAGE

        # T2 > 2*T1 check per hour (both in ns, non-missing)
        t1_v = val_mat[:, t1_idx]
        t2_v = val_mat[:, t2_idx]
        t_viol = np.isfinite(t1_v) & np.isfinite(t2_v) & (t2_v > 2.0 * t1_v)
        if t_viol.any():
            hi, qi = np.where(t_viol)
            fbit_mat[hi, t1_idx[qi]] |= F_T2_GT_2T1
            fbit_mat[hi, t2_idx[qi]] |= F_T2_GT_2T1

        # Gate hierarchy check: cz_gate_error < max(endpoint sx_gate_error) (non-ceiling, > 0)
        if len(cz_pos):
            cv = val_mat[:, cz_pos]
            sa = val_mat[:, cz_sx_a]
            sb = val_mat[:, cz_sx_b]
            smax = np.fmax(sa, sb)
            gh_viol = np.isfinite(cv) & np.isfinite(smax) & (cv < smax)
            if gh_viol.any():
                hi, ci = np.where(gh_viol)
                fbit_mat[hi, cz_pos[ci]] |= F_GATE_HIER

        # Primary status: missing | ceiling | flagged | ok
        has_warn = (fbit_mat & WARN_MASK) != 0
        status_code = np.zeros((n_h, n_keys), dtype=np.int8)  # 0=ok, 1=flagged, 2=ceiling, 3=missing
        status_code[has_warn] = 1
        status_code[ceil_mat] = 2
        status_code[miss_mat] = 3
        status_lut = np.array(["ok", "flagged", "ceiling", "missing"], dtype=object)

        # Avoid setting warn flags on truly missing rows if desired (status still stays 'missing')
        # Strict count check on value nulls: missing and ceiling MUST be null; ok/flagged MUST be finite
        val_flat = val_mat.reshape(N)
        st_flat = status_code.reshape(N)
        assert np.isnan(val_flat[st_flat >= 2]).all(), "Missing/ceiling value not null!"
        assert np.isfinite(val_flat[st_flat <= 1]).all(), "Non-missing/non-ceiling value not finite!"

        # Build Arrow table cleanly (row-major: hours x keys)
        snap_col = np.repeat(m_ticks_s.to_numpy(dtype="datetime64[s]"), n_keys)
        regime_h = np.where(m_ticks < T_REGIME_CUT, "pre_2026-05-08", "post_2026-05-08")
        regime_col = np.repeat(regime_h, n_keys)

        cal_flat = cal_mat.reshape(N)
        cal_arr = pa.array(
            cal_flat,
            mask=miss_mat.reshape(N),
            type=pa.timestamp("us", tz="UTC"),
        )
        val_arr = pa.array(val_mat.reshape(N), from_pandas=True, type=pa.float64())
        age_arr = pa.array(age_mat.reshape(N), from_pandas=True, type=pa.float32())

        flat_fbits = fbit_mat.reshape(N)
        flags_list = decode_flags_cached(flat_fbits)

        tbl = pa.table(
            {
                "snapshot_utc": pa.array(snap_col, type=pa.timestamp("s", tz="UTC")),
                "backend": pa.array(np.full(N, backend, dtype=object), type=pa.string()),
                "property": pa.array(np.tile(k_props, n_h), type=pa.string()),
                "scope": pa.array(np.tile(k_scopes, n_h), type=pa.string()),
                "qubit_a": pa.array(np.tile(k_qa, n_h), type=pa.int16()),
                "qubit_b": pa.array(np.tile(k_qb, n_h), type=pa.int16()),
                "value": val_arr,
                "unit": pa.array(np.tile(k_units, n_h), type=pa.string()),
                "status": pa.array(status_lut[status_code.reshape(N)], type=pa.string()),
                "flags": pa.array(flags_list, type=pa.string()),
                "calibrated_time": cal_arr,
                "age_hours": age_arr,
                "regime": pa.array(regime_col, type=pa.string()),
            },
            schema=SNAPSHOT_ARROW_SCHEMA,
        )

        # Count reconciliation assertion
        n_ok = int((status_code == 0).sum())
        n_fl = int((status_code == 1).sum())
        n_ce = int((status_code == 2).sum())
        n_mi = int((status_code == 3).sum())
        assert n_ok + n_fl + n_ce + n_mi == N == tbl.num_rows

        out_path = os.path.join(b_dir, f"{backend}_{ym}.parquet")
        pq.write_table(tbl, out_path, compression="zstd", compression_level=6, use_dictionary=True)
        fsize = os.path.getsize(out_path)
        fhash = sha256_file(out_path)

        manifest_rows.append({
            "backend": backend,
            "month": ym,
            "file": f"{backend}/{backend}_{ym}.parquet",
            "hours": n_h,
            "keys_per_hour": n_keys,
            "rows": N,
            "ok": n_ok,
            "flagged": n_fl,
            "ceiling": n_ce,
            "missing": n_mi,
            "t2_gt_2t1_cells": int(t_viol.sum()) * 2,
            "stale_cells": int(stale_mat.sum()),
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
        })
        print(
            f"  {backend}_{ym}.parquet: hrs={n_h:3d} rows={N:9,d} "
            f"ok={100*n_ok/N:5.1f}% flag={100*n_fl/N:4.1f}% ceil={100*n_ce/N:4.1f}% miss={100*n_mi/N:4.1f}% "
            f"size={fsize/1e6:5.2f}MB ({time.time()-tm:.1f}s)"
        )
        del tbl, val_mat, cal_mat, miss_mat, ceil_mat, fbit_mat, age_mat, stale_mat, status_code, flags_list

    return adj_df, manifest_rows


def main() -> None:
    os.makedirs(OUT_ROOT, exist_ok=True)
    all_adj = []
    all_manifest = []
    t_all = time.time()
    for b in ["ibm_fez", "ibm_kingston", "ibm_marrakesh", "ibm_torino"]:
        adj_df, m_rows = build_backend_archive(b)
        all_adj.append(adj_df)
        all_manifest.extend(m_rows)

    adj_all = pd.concat(all_adj, ignore_index=True)
    adj_path = os.path.join(OUT_ROOT, "adjustments.parquet")
    adj_all.to_parquet(adj_path, index=False, compression="zstd")

    man_df = pd.DataFrame(all_manifest)
    man_path = os.path.join(OUT_ROOT, "validation_manifest.csv")
    man_df.to_csv(man_path, index=False)

    tot_bytes = man_df["bytes"].sum()
    print("\n" + "=" * 72)
    print(f"DONE in {time.time()-t_all:.1f}s | Revision: {DATASET_REVISION}")
    print(f"Files written: {len(man_df)} monthly Parquets | Total rows: {man_df['rows'].sum():,d}")
    print(f"Archive size: {tot_bytes/1e6:.1f} MB ({tot_bytes/1e9:.3f} GB)")
    print(f"Adjustments logged: {len(adj_all):,d} rows -> {adj_path} ({os.path.getsize(adj_path)/1e6:.2f} MB)")
    print(f"Manifest saved: {man_path}")


if __name__ == "__main__":
    main()
