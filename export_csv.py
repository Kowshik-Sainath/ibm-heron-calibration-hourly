"""
Export readable CSV files from the hourly Parquet archive in `calibration_data/`.

Examples:
  # 1. Single hour snapshot in IBM-style wide CSV (default: T1/T2 in ns)
  python -X utf8 export_csv.py --backend ibm_fez --time "2026-12-18 11:00Z"

  # 2. Same snapshot using India time (IST) and T1/T2 converted to us (matches IBM web CSV)
  python -X utf8 export_csv.py --backend ibm_fez --time "2026-12-18 17:00+05:30" --t12-unit us

  # 3. Single hour snapshot in full long CSV (includes status, flags, calibrated_time, age_hours)
  python -X utf8 export_csv.py --backend ibm_fez --time "2026-12-18 11:00Z" --format long

  # 4. Trend CSV for one property/qubit across multiple hours or days (for Excel plots)
  python -X utf8 export_csv.py --backend ibm_fez --start "2026-12-10" --end "2026-12-20" --property T1 --qubit 0

  # 5. Trend CSV for a two-qubit edge
  python -X utf8 export_csv.py --backend ibm_fez --start "2026-12-10" --end "2026-12-20" --property cz_gate_error --qubit 104 --qubit-b 105
"""

from __future__ import annotations

import argparse
import csv
import os

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_OUT = os.path.join(HERE, "csv_exports")
BACKENDS = ["ibm_fez", "ibm_kingston", "ibm_marrakesh", "ibm_torino"]


def parse_utc(ts_str: str) -> pd.Timestamp:
    ts = pd.Timestamp(ts_str)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def load_hour(backend: str, ts_utc: pd.Timestamp) -> pd.DataFrame:
    ym = ts_utc.strftime("%Y-%m")
    path = os.path.join(HERE, backend, f"{backend}_{ym}.parquet")
    if not os.path.exists(path):
        raise FileNotFoundError(f"Monthly Parquet not found: {path}")
    df = pd.read_parquet(
        path,
        filters=[("snapshot_utc", "==", ts_utc.floor("h"))],
    )
    if len(df) == 0:
        raise ValueError(f"No snapshot found for {backend} at {ts_utc.floor('h')} in {path}")
    return df


def _fmt_num(val: float, is_int: bool = False) -> str:
    if pd.isna(val):
        return ""
    if is_int or val == 0.0:
        if abs(val - round(val)) < 1e-9:
            return str(int(round(val)))
    return f"{val:.16g}"


def to_wide_ibm_csv(df: pd.DataFrame, t12_unit: str = "ns") -> pd.DataFrame:
    scale = 1e-3 if t12_unit == "us" else 1.0
    t1_col = f"T1 ({t12_unit})"
    t2_col = f"T2 ({t12_unit})"
    cols = [
        "Qubit", t1_col, t2_col, "Readout assignment error", "Init error",
        "Prob meas0 prep1", "Prob meas1 prep0", "Readout length (ns)",
        "ID error", "Single-qubit gate length (ns)", "RX error",
        "Z-axis rotation (rz) error", "√x (sx) error", "Pauli-X error",
        "XSLOW error", "Gate length (ns)", "CZ error", "RZZ error",
        "MEASURE error", "MEASURE_2 error", "Operational",
    ]
    n_qubits = int(df["qubit_a"].max()) + 1

    # Leave value blank for missing AND ceiling (already null in Parquet)
    d1 = df[df["qubit_b"] == -1].pivot_table(index="qubit_a", columns="property", values="value", aggfunc="first")
    q2_map: dict[tuple[str, int], list[tuple[int, float]]] = {}
    for prop, grp in df[(df["qubit_b"] != -1) & df["value"].notna()].groupby("property", observed=True):
        for qa, qb, val in zip(grp["qubit_a"].astype(int), grp["qubit_b"].astype(int), grp["value"].astype(float)):
            q2_map.setdefault((prop, qa), []).append((qb, val))

    def fmt_2q(prop: str, qa: int, is_len: bool) -> str:
        items = q2_map.get((prop, qa), [])
        if not items:
            return ""
        items.sort(key=lambda x: x[0])
        return ";".join(f"{nb}:{_fmt_num(v, is_len)}" for nb, v in items)

    rows = []
    for q in range(n_qubits):
        def g(prop: str, is_int: bool = False, mult: float = 1.0) -> str:
            if q in d1.index and prop in d1.columns and pd.notna(d1.loc[q, prop]):
                return _fmt_num(float(d1.loc[q, prop]) * mult, is_int)
            return ""

        rows.append({
            "Qubit": str(q),
            t1_col: g("T1", False, scale),
            t2_col: g("T2", False, scale),
            "Readout assignment error": g("readout_error"),
            "Init error": g("init_error"),
            "Prob meas0 prep1": g("prob_meas0_prep1"),
            "Prob meas1 prep0": g("prob_meas1_prep0"),
            "Readout length (ns)": g("readout_length", True),
            "ID error": g("id_gate_error"),
            "Single-qubit gate length (ns)": g("sx_gate_length", True),
            "RX error": g("rx_gate_error"),
            "Z-axis rotation (rz) error": g("rz_gate_error", True),
            "√x (sx) error": g("sx_gate_error"),
            "Pauli-X error": g("x_gate_error"),
            "XSLOW error": g("xslow_gate_error"),
            "Gate length (ns)": fmt_2q("cz_gate_length", q, True),
            "CZ error": fmt_2q("cz_gate_error", q, False),
            "RZZ error": fmt_2q("rzz_gate_error", q, False),
            "MEASURE error": g("measure_gate_error"),
            "MEASURE_2 error": g("measure_2_gate_error"),
            "Operational": "Yes",
        })
    return pd.DataFrame(rows, columns=cols)


def export_trend(
    backend: str,
    start_utc: pd.Timestamp,
    end_utc: pd.Timestamp,
    prop: str | None,
    qubit: int | None,
    qubit_b: int | None,
    out_dir: str,
) -> str:
    months = sorted(pd.date_range(start_utc, end_utc, freq="MS").strftime("%Y-%m").tolist())
    # Ensure start & end months are always included
    months = sorted(set(months + [start_utc.strftime("%Y-%m"), end_utc.strftime("%Y-%m")]))
    parts = []
    for ym in months:
        path = os.path.join(HERE, backend, f"{backend}_{ym}.parquet")
        if not os.path.exists(path):
            continue
        flts = [("snapshot_utc", ">=", start_utc), ("snapshot_utc", "<=", end_utc)]
        if prop is not None:
            flts.append(("property", "==", prop))
        if qubit is not None:
            flts.append(("qubit_a", "==", qubit))
        if qubit_b is not None:
            flts.append(("qubit_b", "==", qubit_b))
        parts.append(pd.read_parquet(path, filters=flts))
    if not parts:
        raise ValueError("No rows matched your trend filters.")
    df = pd.concat(parts, ignore_index=True).sort_values(["snapshot_utc", "property", "qubit_a", "qubit_b"])
    os.makedirs(out_dir, exist_ok=True)
    p_tag = prop or "allprops"
    q_tag = f"q{qubit}" if qubit is not None else "allq"
    if qubit_b is not None:
        q_tag += f"-{qubit_b}"
    fname = f"{backend}_trend_{p_tag}_{q_tag}_{start_utc.strftime('%Y%m%d')}_{end_utc.strftime('%Y%m%d')}.csv"
    out_path = os.path.join(out_dir, fname)
    df.to_csv(out_path, index=False, encoding="utf-8", lineterminator="\n")
    print(f"Saved trend CSV ({len(df):,d} rows): {out_path}")
    return out_path


def main() -> None:
    ap = argparse.ArgumentParser(description="Export readable CSVs from calibration_data Parquet files.")
    ap.add_argument("--backend", required=True, choices=BACKENDS)
    ap.add_argument("--time", default=None, help="Single hour (e.g. '2026-12-18 11:00Z' or '2026-12-18 17:00+05:30')")
    ap.add_argument("--format", default="wide", choices=["wide", "long"], help="wide=IBM 21-col, long=all columns+flags")
    ap.add_argument("--t12-unit", default="ns", choices=["ns", "us"], help="Unit for T1/T2 in wide CSV (default: ns)")
    ap.add_argument("--start", default=None, help="Trend start time (UTC or offset ISO)")
    ap.add_argument("--end", default=None, help="Trend end time (UTC or offset ISO)")
    ap.add_argument("--property", default=None, help="Filter trend by canonical property (e.g. T1, readout_error, cz_gate_error)")
    ap.add_argument("--qubit", type=int, default=None, help="Filter trend by qubit_a")
    ap.add_argument("--qubit-b", type=int, default=None, help="Filter trend by qubit_b (-1 for 1Q)")
    ap.add_argument("--out-dir", default=DEFAULT_OUT)
    args = ap.parse_args()

    if args.time:
        ts_utc = parse_utc(args.time).floor("h")
        df = load_hour(args.backend, ts_utc)
        os.makedirs(args.out_dir, exist_ok=True)
        tag = ts_utc.strftime("%Y-%m-%dT%H_%M_%SZ")
        if args.format == "wide":
            out_df = to_wide_ibm_csv(df, t12_unit=args.t12_unit)
            out_path = os.path.join(args.out_dir, f"{args.backend}_{tag}_{args.t12_unit}.csv")
            out_df.to_csv(out_path, index=False, encoding="utf-8", quoting=csv.QUOTE_ALL, lineterminator="\n")
        else:
            out_df = df.sort_values(["property", "qubit_a", "qubit_b"])
            out_path = os.path.join(args.out_dir, f"{args.backend}_{tag}_long.csv")
            out_df.to_csv(out_path, index=False, encoding="utf-8", lineterminator="\n")
        print(f"Saved {args.format} CSV ({len(out_df):,d} rows): {out_path}")
    elif args.start and args.end:
        export_trend(
            args.backend,
            parse_utc(args.start),
            parse_utc(args.end),
            args.property,
            args.qubit,
            args.qubit_b,
            args.out_dir,
        )
    else:
        ap.error("Provide either --time for a single snapshot OR both --start and --end for a trend CSV.")


if __name__ == "__main__":
    main()
