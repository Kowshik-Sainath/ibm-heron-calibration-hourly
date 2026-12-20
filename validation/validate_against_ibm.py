"""
Reusable IBM Quantum calibration CSV validator.

Compares a processed snapshot (v1 or v2 Parquet/generation) against an IBM web
download CSV and reports:
  - expected reference keys, matched keys, missing keys, extra keys, duplicate keys
  - unit mismatches (ratios near 1e3 / 1e6 / 1e-3 / 1e-6)
  - absolute error, relative error, MAE, max abs error, max rel error (zero-safe)
  - per-property summary table + calibration timestamp / age for extra keys
  - explicit scope disclaimer (single snapshot does NOT validate full history!)
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent.parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from export_csv import load_hour, parse_utc  # noqa: E402

COL_MAP_1Q: dict[str, tuple[str, float]] = {
    "T1 (us)": ("T1", 1e3),
    "T1 (ns)": ("T1", 1.0),
    "T2 (us)": ("T2", 1e3),
    "T2 (ns)": ("T2", 1.0),
    "Readout assignment error": ("readout_error", 1.0),
    "Init error": ("init_error", 1.0),
    "Prob meas0 prep1": ("prob_meas0_prep1", 1.0),
    "Prob meas1 prep0": ("prob_meas1_prep0", 1.0),
    "Readout length (ns)": ("readout_length", 1.0),
    "ID error": ("id_gate_error", 1.0),
    "Single-qubit gate length (ns)": ("sx_gate_length", 1.0),
    "RX error": ("rx_gate_error", 1.0),
    "Z-axis rotation (rz) error": ("rz_gate_error", 1.0),
    "√x (sx) error": ("sx_gate_error", 1.0),
    "Pauli-X error": ("x_gate_error", 1.0),
    "XSLOW error": ("xslow_gate_error", 1.0),
    "MEASURE error": ("measure_gate_error", 1.0),
    "MEASURE_2 error": ("measure_2_gate_error", 1.0),
}
COL_MAP_2Q: dict[str, tuple[str, float]] = {
    "Gate length (ns)": ("cz_gate_length", 1.0),
    "CZ error": ("cz_gate_error", 1.0),
    "RZZ error": ("rzz_gate_error", 1.0),
}


def parse_ibm_csv(csv_path: Path) -> tuple[dict[tuple[str, int, int], float], int]:
    """Parse IBM wide CSV into (property, qubit_a, qubit_b) -> value in archive units (ns / fraction)."""
    df = pd.read_csv(csv_path, dtype=str).fillna("")
    kv: dict[tuple[str, int, int], float] = {}
    dup_count = 0
    for _, row in df.iterrows():
        qa = int(row["Qubit"])
        for col, (prop, scale) in COL_MAP_1Q.items():
            if col in row and row[col].strip() != "":
                key = (prop, qa, -1)
                if key in kv:
                    dup_count += 1
                kv[key] = float(row[col]) * scale
        for col, (prop, scale) in COL_MAP_2Q.items():
            if col in row and row[col].strip() != "":
                for tok in row[col].split(";"):
                    tok = tok.strip()
                    if not tok:
                        continue
                    nb, val = tok.split(":")
                    key = (prop, qa, int(nb))
                    if key in kv:
                        dup_count += 1
                    kv[key] = float(val) * scale
    return kv, dup_count


def compare_snapshot_to_ibm(
    snap_df: pd.DataFrame,
    ibm_kv: dict[tuple[str, int, int], float],
    rtol: float = 1e-9,
    atol: float = 1e-12,
) -> dict:
    arch_dups = int(snap_df.duplicated(subset=["property", "qubit_a", "qubit_b"]).sum())
    arch_valid = snap_df[snap_df["value"].notna()]
    arch_kv = {
        (str(r.property), int(r.qubit_a), int(r.qubit_b)): float(r.value)
        for r in arch_valid.itertuples(index=False)
    }
    meta_map = {
        (str(r.property), int(r.qubit_a), int(r.qubit_b)): {
            "status": str(r.status),
            "calibrated_time": str(r.calibrated_time) if pd.notna(r.calibrated_time) else None,
            "age_hours": float(r.age_hours) if pd.notna(r.age_hours) else None,
        }
        for r in snap_df.itertuples(index=False)
    }

    common = sorted(set(ibm_kv) & set(arch_kv))
    missing = sorted(set(ibm_kv) - set(arch_kv))
    extra = sorted(set(arch_kv) - set(ibm_kv))

    matched_tol = 0
    unit_suspects = []
    abs_errs = []
    rel_errs = []
    worst = []
    per_prop: dict[str, dict] = {}

    for k in common:
        vi, va = ibm_kv[k], arch_kv[k]
        ae = abs(vi - va)
        re = (0.0 if ae == 0.0 else float("inf")) if vi == 0.0 else ae / abs(vi)
        ok = ae <= max(atol, rtol * abs(vi))
        if ok:
            matched_tol += 1
        abs_errs.append(ae)
        if np.isfinite(re):
            rel_errs.append(re)
        if not ok:
            worst.append({"key": list(k), "ibm": vi, "archive": va, "abs_err": ae, "rel_err": re})
            if va != 0.0:
                ratio = vi / va
                for fac in (1e3, 1e6, 1e-3, 1e-6):
                    if 0.99 * fac <= ratio <= 1.01 * fac:
                        unit_suspects.append({"key": list(k), "ratio": ratio})
                        break
        ps = per_prop.setdefault(k[0], {"n": 0, "ok": 0, "max_ae": 0.0, "max_re": 0.0})
        ps["n"] += 1
        ps["ok"] += int(ok)
        ps["max_ae"] = max(ps["max_ae"], ae)
        if np.isfinite(re):
            ps["max_re"] = max(ps["max_re"], re)

    worst.sort(key=lambda x: -x["abs_err"])
    return {
        "tolerance": {"rtol": rtol, "atol": atol},
        "expected_reference_keys": len(ibm_kv),
        "archive_nonnull_keys": len(arch_kv),
        "archive_duplicate_keys": arch_dups,
        "common_compared": len(common),
        "matched_within_tol": matched_tol,
        "match_pct": (100.0 * matched_tol / len(common)) if common else 0.0,
        "missing_in_archive": len(missing),
        "missing_samples": [{"key": list(k), "archive_meta": meta_map.get(k)} for k in missing[:10]],
        "extra_in_archive": len(extra),
        "extra_samples": [{"key": list(k), "archive_value": arch_kv[k], "archive_meta": meta_map.get(k)} for k in extra[:10]],
        "unit_mismatch_suspects": len(unit_suspects),
        "mae": float(np.mean(abs_errs)) if abs_errs else 0.0,
        "max_abs_err": float(np.max(abs_errs)) if abs_errs else 0.0,
        "max_rel_err": float(np.max(rel_errs)) if rel_errs else 0.0,
        "worst_mismatches": worst[:10],
        "per_property": per_prop,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="Validate calibration archive snapshot against IBM CSV.")
    ap.add_argument("--archive-dir", required=True, type=Path)
    ap.add_argument("--backend", required=True)
    ap.add_argument("--time", required=True)
    ap.add_argument("--ibm-csv", required=True, type=Path)
    ap.add_argument("--policy", default="retrospective", choices=["retrospective", "causal"])
    ap.add_argument("--rtol", type=float, default=1e-9)
    ap.add_argument("--atol", type=float, default=1e-12)
    args = ap.parse_args()

    ibm_kv, ibm_dups = parse_ibm_csv(args.ibm_csv)
    snap_df = load_hour(args.archive_dir, args.backend, parse_utc(args.time), policy=args.policy)
    rep = compare_snapshot_to_ibm(snap_df, ibm_kv, rtol=args.rtol, atol=args.atol)
    rep["ibm_csv_duplicate_keys"] = ibm_dups
    rep["scope_note"] = (
        "Single-snapshot validation only. Does NOT independently verify other backends, "
        "other dates, or the pre-2026-05-08 seconds-labeled-us historical regime."
    )
    print(json.dumps(rep, indent=2))


if __name__ == "__main__":
    main()
