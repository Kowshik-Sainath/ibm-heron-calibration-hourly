"""
Export readable CSV files from either a v1 monthly Parquet archive OR a v2
generation-published archive (including on-demand collector-causal snapshots
from the normalized event layer!).

Fixes over v1:
- Defaults `"Operational"` to `"Unknown"` instead of fabricating `"Yes"`.
  Accepts optional `--operational-csv` (columns: `Qubit,Operational`) to supply
  independently sourced IBM operational metadata.
- Uses authoritative `BACKEND_N_QUBITS[backend]` instead of `df["qubit_a"].max() + 1`.
- Linux/Windows portable via `pathlib`.
- Supports `--policy retrospective | causal` via the normalized event layer.
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path
import sys

import pandas as pd

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from calibration_pipeline.io_atomic import resolve_generation_dir  # noqa: E402
from calibration_pipeline.schema import BACKEND_N_QUBITS  # noqa: E402
from calibration_pipeline.snapshots import snapshot as build_snapshot_from_events  # noqa: E402

BACKENDS = list(BACKEND_N_QUBITS.keys())


def parse_utc(ts_str: str) -> pd.Timestamp:
    ts = pd.Timestamp(ts_str)
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def _resolve_data_root(archive_dir: Path) -> Path:
    """Return active v2 generation dir if CURRENT.json exists, else v1 archive_dir."""
    if (archive_dir / "CURRENT.json").exists():
        return resolve_generation_dir(archive_dir)
    return archive_dir


def load_hour(
    archive_dir: Path,
    backend: str,
    ts_utc: pd.Timestamp,
    policy: str = "retrospective",
) -> pd.DataFrame:
    data_root = _resolve_data_root(archive_dir)
    ts_h = ts_utc.floor("h")

    # Prefer materialized monthly Parquet for matching policy
    pol_prefix = "" if policy == "retrospective" else f"{policy}/"
    ym = ts_h.strftime("%Y-%m")
    path = data_root / pol_prefix / backend / f"{backend}_{ym}.parquet"
    if path.exists():
        df = pd.read_parquet(path, filters=[("snapshot_utc", "==", ts_h)])
        if len(df) > 0:
            return df

    # Fallback: reconstruct on demand from v2 normalized event layer!
    ev_path = data_root / "events" / backend / f"{backend}_events.parquet"
    if ev_path.exists():
        ev_df = pd.read_parquet(ev_path)
        return build_snapshot_from_events(ev_df, backend=backend, timestamp_utc=ts_h, policy=policy)

    raise FileNotFoundError(
        f"Snapshot not found for {backend} at {ts_h} (policy={policy}). "
        f"Checked {path} and {ev_path}."
    )


def _fmt_num(val: float, is_int: bool = False) -> str:
    if pd.isna(val):
        return ""
    if is_int or val == 0.0:
        if abs(val - round(val)) < 1e-9:
            return str(int(round(val)))
    return f"{val:.16g}"


def _load_operational_map(op_csv: Path | None) -> dict[int, str]:
    if op_csv is None:
        return {}
    odf = pd.read_csv(op_csv, dtype=str).fillna("")
    if "Qubit" not in odf.columns or "Operational" not in odf.columns:
        raise ValueError(f"--operational-csv must have columns 'Qubit' and 'Operational'; got {list(odf.columns)}")
    return {int(r["Qubit"]): (r["Operational"].strip() or "Unknown") for _, r in odf.iterrows()}


def to_wide_ibm_csv(
    df: pd.DataFrame,
    backend: str,
    t12_unit: str = "ns",
    operational_default: str = "Unknown",
    operational_map: dict[int, str] | None = None,
) -> pd.DataFrame:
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
    n_qubits = BACKEND_N_QUBITS.get(backend, int(df["qubit_a"].max()) + 1 if len(df) else 0)
    op_map = operational_map or {}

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
            "Operational": op_map.get(q, operational_default),
        })
    return pd.DataFrame(rows, columns=cols)


def export_trend(
    archive_dir: Path,
    backend: str,
    start_utc: pd.Timestamp,
    end_utc: pd.Timestamp,
    prop: str | None,
    qubit: int | None,
    qubit_b: int | None,
    out_dir: Path,
    policy: str = "retrospective",
) -> Path:
    data_root = _resolve_data_root(archive_dir)
    pol_prefix = "" if policy == "retrospective" else f"{policy}/"
    months = sorted(set(
        pd.date_range(start_utc, end_utc, freq="MS").strftime("%Y-%m").tolist()
        + [start_utc.strftime("%Y-%m"), end_utc.strftime("%Y-%m")]
    ))
    parts = []
    for ym in months:
        path = data_root / pol_prefix / backend / f"{backend}_{ym}.parquet"
        if not path.exists():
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
    out_dir.mkdir(parents=True, exist_ok=True)
    p_tag = prop or "allprops"
    q_tag = f"q{qubit}" if qubit is not None else "allq"
    if qubit_b is not None:
        q_tag += f"-{qubit_b}"
    out_path = out_dir / f"{backend}_trend_{p_tag}_{q_tag}_{start_utc.strftime('%Y%m%d')}_{end_utc.strftime('%Y%m%d')}.csv"
    df.to_csv(out_path, index=False, encoding="utf-8", lineterminator="\n")
    print(f"Saved trend CSV ({len(df):,d} rows): {out_path}")
    return out_path


def main() -> None:
    ap = argparse.ArgumentParser(description="Export readable CSVs from calibration archive (v1 or v2).")
    ap.add_argument("--archive-dir", type=Path, default=HERE, help="Archive root (v1 dir or v2 root containing CURRENT.json)")
    ap.add_argument("--backend", required=True, choices=BACKENDS)
    ap.add_argument("--time", default=None, help="Single hour (e.g. '2026-12-18 11:00Z' or '2026-12-18 17:00+05:30')")
    ap.add_argument("--policy", default="retrospective", choices=["retrospective", "causal"])
    ap.add_argument("--format", default="wide", choices=["wide", "long"])
    ap.add_argument("--t12-unit", default="ns", choices=["ns", "us"])
    ap.add_argument("--operational-default", default="Unknown", help="Default value when operational status is unavailable")
    ap.add_argument("--operational-csv", type=Path, default=None, help="Optional CSV with columns Qubit,Operational")
    ap.add_argument("--start", default=None)
    ap.add_argument("--end", default=None)
    ap.add_argument("--property", default=None)
    ap.add_argument("--qubit", type=int, default=None)
    ap.add_argument("--qubit-b", type=int, default=None)
    ap.add_argument("--out-dir", type=Path, default=HERE / "csv_exports")
    args = ap.parse_args()

    if args.time:
        ts_utc = parse_utc(args.time).floor("h")
        df = load_hour(args.archive_dir, args.backend, ts_utc, policy=args.policy)
        args.out_dir.mkdir(parents=True, exist_ok=True)
        tag = ts_utc.strftime("%Y-%m-%dT%H_%M_%SZ")
        pol_tag = "" if args.policy == "retrospective" else "_causal"
        if args.format == "wide":
            op_map = _load_operational_map(args.operational_csv)
            out_df = to_wide_ibm_csv(
                df,
                backend=args.backend,
                t12_unit=args.t12_unit,
                operational_default=args.operational_default,
                operational_map=op_map,
            )
            out_path = args.out_dir / f"{args.backend}_{tag}{pol_tag}_{args.t12_unit}.csv"
            out_df.to_csv(out_path, index=False, encoding="utf-8", quoting=csv.QUOTE_ALL, lineterminator="\n")
        else:
            out_df = df.sort_values(["property", "qubit_a", "qubit_b"])
            out_path = args.out_dir / f"{args.backend}_{tag}{pol_tag}_long.csv"
            out_df.to_csv(out_path, index=False, encoding="utf-8", lineterminator="\n")
        print(f"Saved {args.format} CSV ({len(out_df):,d} rows): {out_path}")
    elif args.start and args.end:
        export_trend(
            args.archive_dir,
            args.backend,
            parse_utc(args.start),
            parse_utc(args.end),
            args.property,
            args.qubit,
            args.qubit_b,
            args.out_dir,
            policy=args.policy,
        )
    else:
        ap.error("Provide either --time OR both --start and --end.")


if __name__ == "__main__":
    main()
