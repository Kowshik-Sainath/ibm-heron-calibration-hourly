"""
Fixed schemas, property inventories, and separated flag categories for v2 archive.

- Normalized event layer retains ALL 31 non-threshold IBM calibration properties
  (excludes 4 arbitrary-unit discriminator thresholds + 16 weather/space-weather cols incl. SN).
- Hourly snapshot layer preserves the fixed 19-property IBM-parity schema by default
  (backward compatible with v1 / IBM CSV export).
- Flag categories are strictly separated:
    1. Hard data-integrity errors  -> `integrity_flags`
    2. Physical-model constraints  -> `physics_flags`
    3. Data-quality warnings       -> `quality_flags`
    4. Diagnostic heuristics       -> `heuristic_flags`
    5. Statistical anomalies       -> computed in separate `anomaly.py`
    6. Simulator eligibility       -> derived policy, never mutating source values
"""

from __future__ import annotations

import pyarrow as pa

SCHEMA_VERSION = "2.0.0"

# All 31 non-threshold upstream calibration properties: property -> (scope, target_unit)
EVENT_PROP_META: dict[str, tuple[str, str]] = {
    "T1": ("qubit", "ns"),
    "T2": ("qubit", "ns"),
    "readout_error": ("qubit", "fraction"),
    "init_error": ("qubit", "fraction"),
    "prob_meas0_prep1": ("qubit", "fraction"),
    "prob_meas1_prep0": ("qubit", "fraction"),
    "readout_length": ("qubit", "ns"),
    "id_gate_error": ("gate1q", "fraction"),
    "id_gate_length": ("gate1q", "ns"),
    "rx_gate_error": ("gate1q", "fraction"),
    "rx_gate_length": ("gate1q", "ns"),
    "rz_gate_error": ("gate1q", "fraction"),
    "rz_gate_length": ("gate1q", "ns"),
    "sx_gate_error": ("gate1q", "fraction"),
    "sx_gate_length": ("gate1q", "ns"),
    "x_gate_error": ("gate1q", "fraction"),
    "x_gate_length": ("gate1q", "ns"),
    "xslow_gate_error": ("gate1q", "fraction"),
    "xslow_gate_length": ("gate1q", "ns"),
    "cz_gate_error": ("gate2q", "fraction"),
    "cz_gate_length": ("gate2q", "ns"),
    "rzz_gate_error": ("gate2q", "fraction"),
    "rzz_gate_length": ("gate2q", "ns"),
    "measure_gate_error": ("gate1q", "fraction"),
    "measure_gate_length": ("gate1q", "ns"),
    "measure_2_gate_error": ("gate1q", "fraction"),
    "measure_2_gate_length": ("gate1q", "ns"),
    "reset_gate_length": ("gate1q", "ns"),
    "reset_2_gate_length": ("gate1q", "ns"),
    "measure_reset_gate_length": ("gate1q", "ns"),
    "measure_reset_2_gate_length": ("gate1q", "ns"),
}

# Excluded raw properties (4 arbitrary-unit discriminator thresholds)
EXCLUDED_THRESHOLD_PROPS: tuple[str, ...] = (
    "measure_threshold",
    "measure_2_threshold",
    "measure_reset_threshold",
    "measure_reset_2_threshold",
)

EVENT_PROPS: list[str] = sorted(EVENT_PROP_META.keys())
EVENT_PROPS_1Q: set[str] = {p for p, (sc, _) in EVENT_PROP_META.items() if sc in ("qubit", "gate1q")}
EVENT_PROPS_2Q: set[str] = {p for p, (sc, _) in EVENT_PROP_META.items() if sc == "gate2q"}

# Fixed 19-property IBM-parity hourly schema (backward compatible with v1)
HOURLY_PROP_META: dict[str, tuple[str, str]] = {
    p: EVENT_PROP_META[p]
    for p in [
        "T1", "T2", "readout_error", "init_error",
        "prob_meas0_prep1", "prob_meas1_prep0", "readout_length",
        "id_gate_error", "sx_gate_length", "rx_gate_error",
        "rz_gate_error", "sx_gate_error", "x_gate_error",
        "xslow_gate_error", "cz_gate_length", "cz_gate_error",
        "rzz_gate_error", "measure_gate_error", "measure_2_gate_error",
    ]
}
HOURLY_PROPS: list[str] = sorted(HOURLY_PROP_META.keys())
HOURLY_PROPS_1Q: list[str] = sorted(p for p, (sc, _) in HOURLY_PROP_META.items() if sc in ("qubit", "gate1q"))
HOURLY_PROPS_2Q: list[str] = sorted(p for p, (sc, _) in HOURLY_PROP_META.items() if sc == "gate2q")

READOUT_FLIP_PROPS: frozenset[str] = frozenset({"prob_meas0_prep1", "prob_meas1_prep0"})
READOUT_SUMMARY_PROPS: frozenset[str] = frozenset({"readout_error", "measure_gate_error", "measure_2_gate_error"})

BACKEND_N_QUBITS: dict[str, int] = {
    "ibm_fez": 156,
    "ibm_kingston": 156,
    "ibm_marrakesh": 156,
    "ibm_torino": 133,
}

# Cadence-based staleness thresholds (hours) grounded in post-2026-05-08 cadence
STALE_HOURS: dict[str, float] = {
    "T1": 96.0, "T2": 96.0,
    "readout_error": 24.0, "prob_meas0_prep1": 24.0, "prob_meas1_prep0": 24.0,
    "measure_gate_error": 24.0, "init_error": 24.0,
    "cz_gate_error": 48.0, "sx_gate_error": 48.0, "rzz_gate_error": 48.0,
    "id_gate_error": 72.0, "x_gate_error": 72.0, "rx_gate_error": 72.0,
    "xslow_gate_error": 96.0, "measure_2_gate_error": 72.0,
}

REGIME_CUT_UTC = "2026-05-08T00:00:00Z"
OUTAGE_START_UTC = "2026-11-13T00:00:00Z"
OUTAGE_END_UTC = "2026-11-18T23:59:59Z"
T_MIN_SANE_UTC = "2020-01-01T00:00:00Z"

# Separated bit flags (single shared source of truth — NO magic literals anywhere!)
# Quality warnings (data-quality & staleness)
QF_STALE              = 1 << 0
QF_NEAR_CEILING       = 1 << 1   # 0.999 <= value < 1.0 (NOT masked)
QF_EXACT_1_RO         = 1 << 2   # readout flip == 1.0 (mathematically possible, review!)
QF_CEILING_GATE       = 1 << 3   # gate error >= 0.999 (IBM failed calibration ceiling)
QF_CEILING_DISAGREE   = 1 << 4   # val>=0.999 disagrees with upstream is_failure_ceiling
QF_AMBIGUOUS_UNIT     = 1 << 5
QF_NEG_OBS_AGE        = 1 << 6   # calibrated_time > observed_time (clock skew)
QF_OUTAGE_NOV2026     = 1 << 7
QF_RO_TRIPLE_MIXED_CT = 1 << 8   # hourly snapshot mixes readout calibrated_times
QF_RO_TRIPLE_MISMATCH = 1 << 9   # readout_error != (p01+p10)/2 at EQUAL calibrated_time
QF_SEC_TO_NS_FIXED    = 1 << 10  # provenance info: pre-May T1/T2 rescaled s -> ns

QUALITY_FLAG_NAMES: tuple[tuple[int, str], ...] = (
    (QF_STALE, "stale"),
    (QF_NEAR_CEILING, "near_ceiling_ge_999"),
    (QF_EXACT_1_RO, "exact_1_readout_prob"),
    (QF_CEILING_GATE, "ceiling_gate"),
    (QF_CEILING_DISAGREE, "ceiling_upstream_disagree"),
    (QF_AMBIGUOUS_UNIT, "ambiguous_unit"),
    (QF_NEG_OBS_AGE, "neg_obs_age"),
    (QF_OUTAGE_NOV2026, "outage_nov2026"),
    (QF_RO_TRIPLE_MIXED_CT, "ro_triple_mixed_ct"),
    (QF_RO_TRIPLE_MISMATCH, "ro_triple_mismatch"),
    (QF_SEC_TO_NS_FIXED, "sec_to_ns_fixed"),
)

# Physical-model constraints (measurements preserved untouched!)
PF_T2_GT_2T1     = 1 << 0
PF_T12_OUT_RANGE = 1 << 1   # < 1,000 ns or > 1,000,000 ns

PHYSICS_FLAG_NAMES: tuple[tuple[int, str], ...] = (
    (PF_T2_GT_2T1, "t2_gt_2t1"),
    (PF_T12_OUT_RANGE, "t12_out_of_range"),
)

# Diagnostic heuristics (NOT validity faults; never discard real degradation!)
HF_HIGH_1Q_GATE = 1 << 0   # 1Q gate error (id/rx/sx/x/xslow/init) > 0.05 (non-ceiling)
HF_HIGH_2Q_GATE = 1 << 1   # 2Q gate error (cz/rzz) > 0.20 (non-ceiling)
HF_HIGH_RO_FLIP = 1 << 2   # prob_meas0_prep1 / prob_meas1_prep0 > 0.5 (separate from 1Q gate!)
HF_HIGH_RO_ERR  = 1 << 3   # readout_error / measure* error > 0.25
HF_PROB_ZERO    = 1 << 4   # non-rz error/prob == 0.0
HF_LEN_BAND     = 1 << 5   # non-rz length outside [10, 5000] ns
HF_RO_OFF_8192  = 1 << 6   # readout prob off 1/8192 grid (info: 1/10000 exists!)
HF_GATE_HIER    = 1 << 7   # cz_gate_error < max(endpoint sx_gate_error) (heuristic only)

HEURISTIC_FLAG_NAMES: tuple[tuple[int, str], ...] = (
    (HF_HIGH_1Q_GATE, "high_err_1q_gate"),
    (HF_HIGH_2Q_GATE, "high_err_2q_gate"),
    (HF_HIGH_RO_FLIP, "high_ro_flip_gt_05"),
    (HF_HIGH_RO_ERR, "high_ro_err_gt_25"),
    (HF_PROB_ZERO, "prob_zero"),
    (HF_LEN_BAND, "len_band"),
    (HF_RO_OFF_8192, "ro_off_8192_grid"),
    (HF_GATE_HIER, "gate_hierarchy"),
)

# Normalized Event Layer Arrow Schema (Layer 1)
EVENT_ARROW_SCHEMA = pa.schema([
    ("backend", pa.string()),
    ("property_family", pa.string()),
    ("property", pa.string()),
    ("scope", pa.string()),
    ("qubit_a", pa.int16()),
    ("qubit_b", pa.int16()),
    ("raw_value", pa.float64()),
    ("raw_unit", pa.string()),
    ("normalized_value", pa.float64()),
    ("normalized_unit", pa.string()),
    ("conversion_rule", pa.string()),
    ("calibrated_time", pa.timestamp("us", tz="UTC")),
    ("observed_time", pa.timestamp("us", tz="UTC")),
    ("first_observed_time", pa.timestamp("us", tz="UTC")),
    ("available_time", pa.timestamp("us", tz="UTC")),
    ("snapshot_update_time", pa.timestamp("us", tz="UTC")),
    ("is_new_measurement", pa.bool_()),
    ("upstream_is_failure_ceiling", pa.bool_()),
    ("ceiling_class", pa.string()),      # none | near_ceiling_ge_999 | exact_1_readout_prob | exact_1_gate_ceiling | gate_ge_999_ceiling
    ("quality_status", pa.string()),     # ok | warning | ceiling | ambiguous_unit | invalid
    ("quality_flags", pa.string()),
    ("physics_flags", pa.string()),
    ("heuristic_flags", pa.string()),
    ("source_revision", pa.string()),
])

# Hourly Snapshot Layer Arrow Schema (Layer 2, fixed 19-property IBM parity, timestamp[us])
HOURLY_ARROW_SCHEMA = pa.schema([
    ("snapshot_utc", pa.timestamp("us", tz="UTC")),
    ("policy", pa.string()),             # retrospective | causal
    ("backend", pa.string()),
    ("property", pa.string()),
    ("scope", pa.string()),
    ("qubit_a", pa.int16()),
    ("qubit_b", pa.int16()),
    ("value", pa.float64()),             # null for missing, gate ceiling, ambiguous_unit, invalid
    ("unit", pa.string()),
    ("status", pa.string()),             # ok | warning | ceiling | missing | ambiguous_unit | invalid
    ("ceiling_class", pa.string()),
    ("quality_flags", pa.string()),
    ("physics_flags", pa.string()),
    ("heuristic_flags", pa.string()),
    ("calibrated_time", pa.timestamp("us", tz="UTC")),
    ("first_observed_time", pa.timestamp("us", tz="UTC")),
    ("available_time", pa.timestamp("us", tz="UTC")),
    ("age_hours", pa.float64()),
    ("regime", pa.string()),
    ("source_revision", pa.string()),
])

# Value-aware adjustments audit log schema
ADJUSTMENTS_ARROW_SCHEMA = pa.schema([
    ("backend", pa.string()),
    ("property", pa.string()),
    ("qubit_a", pa.int16()),
    ("qubit_b", pa.int16()),
    ("calibrated_time", pa.timestamp("us", tz="UTC")),
    ("field", pa.string()),
    ("old_value", pa.float64()),
    ("new_value", pa.float64()),
    ("raw_unit", pa.string()),
    ("normalized_unit", pa.string()),
    ("reason", pa.string()),
    ("source_revision", pa.string()),
    ("generation_id", pa.string()),
])


def decode_bitmask(codes, lut: tuple[tuple[int, str], ...]) -> list[str]:
    """Fast cached decoder from int32 bitmask array to pipe-delimited string list."""
    cache: dict[int, str] = {0: ""}
    out: list[str] = []
    for c in codes.tolist():
        s = cache.get(c)
        if s is None:
            s = "|".join(name for bit, name in lut if c & bit)
            cache[c] = s
        out.append(s)
    return out
