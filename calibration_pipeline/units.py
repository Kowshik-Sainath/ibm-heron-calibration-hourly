"""
Versioned unit-normalization policy and registry for IBM Heron calibration data.

Design rules:
1. Always inspect the explicitly declared upstream `unit` column first.
2. Apply ordinary conversions (s, ms, us, ns -> ns) from declared units.
3. Apply magnitude-based exception rules ONLY inside explicitly documented,
   empirically verified upstream inconsistency regimes in UNIT_CORRECTION_REGISTRY.
4. Never silently guess units outside verified regimes: flag `ambiguous_unit`.
5. Preserve `raw_value`, `raw_unit`, `normalized_value`, `normalized_unit`, and
   `conversion_rule` on every event record.
"""

from __future__ import annotations

from dataclasses import dataclass
import numpy as np
import pandas as pd

UNIT_POLICY_VERSION = "2.0.0"

# Canonical conversion factors to nanoseconds (ns)
TIME_UNIT_TO_NS: dict[str, float] = {
    "s": 1e9,
    "sec": 1e9,
    "seconds": 1e9,
    "ms": 1e6,
    "us": 1e3,
    "µs": 1e3,
    "μs": 1e3,
    "ns": 1.0,
    "ps": 1e-3,
}

EMPTY_UNIT_TOKENS = {"", "none", "nan", "<na>", "null"}


@dataclass(frozen=True)
class UnitExceptionRule:
    """Explicit registry entry for a verified upstream unit-labeling defect."""

    rule_id: str
    properties: tuple[str, ...]
    backends: tuple[str, ...]
    obs_start_utc: str
    obs_end_utc: str
    declared_unit: str
    inferred_unit: str
    conversion_factor: float
    value_upper_bound: float
    source_revisions: tuple[str, ...]
    evidence: str
    validation_status: str


# Verified upstream unit inconsistency registry (Phase A audit, 2026-12-20).
# Empirically, max(seconds regime) = 0.000696 s, min(us regime) = 0.5714 us (821x gap).
# Regime exceptions are strictly bounded to verified observed_time windows and are
# NOT automatically extended to arbitrary future dates.
UNIT_CORRECTION_REGISTRY: tuple[UnitExceptionRule, ...] = (
    UnitExceptionRule(
        rule_id="t12_sec_labeled_us_pre_2026_05_08",
        properties=("T1", "T2"),
        backends=("ibm_fez", "ibm_kingston", "ibm_marrakesh", "ibm_torino"),
        obs_start_utc="2026-01-31T00:00:00Z",
        obs_end_utc="2026-05-08T00:00:00Z",
        declared_unit="us",
        inferred_unit="s",
        conversion_factor=1e9,
        value_upper_bound=0.001,  # 1 ms upper bound for seconds-encoded Heron T1/T2
        source_revisions=(
            "44955b8831e2bc1765f0dbfe38c40aabccc198c5",
            "dd20e3056deb71a57be16b5ca838aa8f76fb253b",
        ),
        evidence=(
            "81,072 rows across 4 backends (fez=29,556, kingston=14,192, "
            "marrakesh=25,635, torino=11,689) have raw unit='us' with values "
            "2.73e-6..6.96e-4 (matching 2.7 us..696 us when treated as seconds). "
            "Clean 821x gap to min(us regime)=0.5714 us (marrakesh q103 2026-10-20)."
        ),
        validation_status="verified_empirical_distribution_pending_pre_may_ibm_csv",
    ),
)


def _clean_unit_series(unit_series: pd.Series) -> np.ndarray:
    """Normalize raw unit labels to stripped lowercase strings ('' for null)."""
    raw = unit_series.astype("string").fillna("")
    arr = raw.str.strip().str.lower().to_numpy(dtype=object)
    return np.array(["" if (u in EMPTY_UNIT_TOKENS) else u for u in arr], dtype=object)


def normalize_units(
    df: pd.DataFrame,
    backend: str,
    allow_registry_exceptions: bool = True,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """
    Normalize raw calibration values to standard units (`ns` or `fraction`).

    Expects `df` to contain columns: `property`, `value`, `unit`, `observed_time`.
    All positional arrays are derived strictly from the current row order of `df`
    (never from pre-sort masks).

    Returns
    -------
    normalized_value : float64 array (NaN where ambiguous_unit or invalid)
    normalized_unit  : object str array ("ns", "fraction", or "unknown")
    conversion_rule  : object str array documenting exact rule applied per row
    is_ambiguous     : bool array (True if unit could not be confidently determined)
    """
    n = len(df)
    if n == 0:
        return (
            np.empty(0, dtype=np.float64),
            np.empty(0, dtype=object),
            np.empty(0, dtype=object),
            np.zeros(0, dtype=bool),
        )

    props = df["property"].astype(str).to_numpy(dtype=object)
    raw_vals = df["value"].to_numpy(dtype=np.float64)
    raw_units = _clean_unit_series(df["unit"])
    obs_ts = pd.to_datetime(df["observed_time"], utc=True)

    is_t12 = np.isin(props, ["T1", "T2"])
    is_len = np.array([p.endswith("_length") for p in props], dtype=bool)
    is_time = is_t12 | is_len
    is_prob = np.array([p.endswith("_error") or p.startswith("prob_") for p in props], dtype=bool)

    norm_val = np.full(n, np.nan, dtype=np.float64)
    norm_unit = np.full(n, "unknown", dtype=object)
    rule = np.full(n, "ambiguous_unit", dtype=object)
    is_ambig = np.ones(n, dtype=bool)

    # 1. Ordinary explicit-unit handling for time/length properties
    for u_tok, factor in TIME_UNIT_TO_NS.items():
        m = is_time & (raw_units == u_tok) & np.isfinite(raw_vals)
        if not m.any():
            continue
        if u_tok == "ns":
            norm_val[m] = raw_vals[m]
            rule[m] = "declared_ns_identity"
        else:
            norm_val[m] = raw_vals[m] * factor
            rule[m] = f"declared_{u_tok}_to_ns"
        norm_unit[m] = "ns"
        is_ambig[m] = False

    # 2. Apply verified upstream exception registry ONLY within documented regimes
    if allow_registry_exceptions:
        for exc in UNIT_CORRECTION_REGISTRY:
            if backend not in exc.backends:
                continue
            p_mask = np.isin(props, list(exc.properties))
            u_mask = raw_units == exc.declared_unit.lower()
            t_start = pd.Timestamp(exc.obs_start_utc)
            t_end = pd.Timestamp(exc.obs_end_utc)
            t_mask = ((obs_ts >= t_start) & (obs_ts < t_end)).to_numpy(dtype=bool)
            v_mask = np.isfinite(raw_vals) & (raw_vals > 0.0) & (raw_vals < exc.value_upper_bound)
            hit = p_mask & u_mask & t_mask & v_mask
            if hit.any():
                norm_val[hit] = raw_vals[hit] * exc.conversion_factor
                norm_unit[hit] = "ns"
                rule[hit] = exc.rule_id
                is_ambig[hit] = False

    # 3. Guard against ambiguous T1/T2 values labeled "us" inside [0.001, 0.5)
    #    (too large for typical seconds-encoded <1ms, suspiciously small for us)
    #    Also guard ANY T1/T2 labeled "us" with value < 0.001 OUTSIDE verified regime!
    t12_us_suspicious = is_t12 & (raw_units == "us") & np.isfinite(raw_vals) & (
        ((raw_vals >= 0.001) & (raw_vals < 0.5))
        | ((raw_vals < 0.001) & (rule != "t12_sec_labeled_us_pre_2026_05_08"))
    )
    if t12_us_suspicious.any():
        norm_val[t12_us_suspicious] = np.nan
        norm_unit[t12_us_suspicious] = "ns"
        rule[t12_us_suspicious] = "ambiguous_unit_t12_us_out_of_regime"
        is_ambig[t12_us_suspicious] = True

    # 4. Negative or non-finite time/length values cannot be validly normalized
    bad_time = is_time & ((~np.isfinite(raw_vals)) | (raw_vals < 0.0) | (is_t12 & (raw_vals == 0.0)))
    if bad_time.any():
        norm_val[bad_time] = np.nan
        rule[bad_time] = "invalid_time_value"
        is_ambig[bad_time] = True

    # 5. Dimensionless error/probability properties
    prob_ok = is_prob & (raw_units == "") & np.isfinite(raw_vals) & (raw_vals >= 0.0) & (raw_vals <= 1.0)
    if prob_ok.any():
        norm_val[prob_ok] = raw_vals[prob_ok]
        norm_unit[prob_ok] = "fraction"
        rule[prob_ok] = "dimensionless_identity"
        is_ambig[prob_ok] = False

    # Probability carrying an unexpected unit label -> ambiguous (do NOT guess % vs fraction)
    prob_bad_unit = is_prob & (raw_units != "")
    if prob_bad_unit.any():
        norm_val[prob_bad_unit] = np.nan
        norm_unit[prob_bad_unit] = "fraction"
        rule[prob_bad_unit] = "ambiguous_unit_prob_unexpected_label"
        is_ambig[prob_bad_unit] = True

    # Probability outside [0, 1] or non-finite -> invalid
    prob_bad_val = is_prob & (raw_units == "") & ((~np.isfinite(raw_vals)) | (raw_vals < 0.0) | (raw_vals > 1.0))
    if prob_bad_val.any():
        norm_val[prob_bad_val] = np.nan
        norm_unit[prob_bad_val] = "fraction"
        rule[prob_bad_val] = "invalid_probability_range"
        is_ambig[prob_bad_val] = True

    return norm_val, norm_unit, rule, is_ambig


def registry_as_records() -> list[dict]:
    """Export UNIT_CORRECTION_REGISTRY as JSON/CSV-serializable dicts."""
    return [
        {
            "rule_id": r.rule_id,
            "properties": ",".join(r.properties),
            "backends": ",".join(r.backends),
            "obs_start_utc": r.obs_start_utc,
            "obs_end_utc": r.obs_end_utc,
            "declared_unit": r.declared_unit,
            "inferred_unit": r.inferred_unit,
            "conversion_factor": r.conversion_factor,
            "value_upper_bound": r.value_upper_bound,
            "source_revisions": ",".join(r.source_revisions),
            "evidence": r.evidence,
            "validation_status": r.validation_status,
        }
        for r in UNIT_CORRECTION_REGISTRY
    ]
