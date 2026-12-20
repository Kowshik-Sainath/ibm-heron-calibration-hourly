"""
Semantic comparator for:
  1. Full rebuild vs incremental sync generations (must be semantically identical).
  2. v1 archive vs v2 archive (value parity + flag changes explained).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent.parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

from calibration_pipeline.io_atomic import resolve_generation_dir  # noqa: E402


def compare_tables_semantic(df_a: pd.DataFrame, df_b: pd.DataFrame, key_cols: list[str]) -> dict:
    """Compare two snapshot DataFrames semantically independent of row order."""
    cols_a = sorted(df_a.columns.tolist())
    cols_b = sorted(df_b.columns.tolist())
    if cols_a != cols_b:
        return {"equal": False, "reason": "column_mismatch", "only_a": sorted(set(cols_a) - set(cols_b)), "only_b": sorted(set(cols_b) - set(cols_a))}

    a = df_a.sort_values(key_cols, kind="mergesort").reset_index(drop=True)
    b = df_b.sort_values(key_cols, kind="mergesort").reset_index(drop=True)
    if len(a) != len(b):
        return {"equal": False, "reason": "row_count_mismatch", "rows_a": len(a), "rows_b": len(b)}

    diffs = {}
    for c in cols_a:
        sa, sb = a[c], b[c]
        if pd.api.types.is_float_dtype(sa):
            va = sa.to_numpy(dtype=np.float64)
            vb = sb.to_numpy(dtype=np.float64)
            both_nan = np.isnan(va) & np.isnan(vb)
            bad = (~both_nan) & (~np.isclose(va, vb, rtol=1e-12, atol=1e-15, equal_nan=True))
            cnt = int(bad.sum())
        else:
            cnt = int((sa.astype("string").fillna("<NA>") != sb.astype("string").fillna("<NA>")).sum())
        if cnt:
            diffs[c] = cnt

    return {"equal": len(diffs) == 0, "rows": len(a), "column_diffs": diffs}


def compare_v2_generations(gen_a_root: Path, gen_b_root: Path, policy: str = "retrospective") -> dict:
    da = resolve_generation_dir(gen_a_root) if (gen_a_root / "CURRENT.json").exists() else gen_a_root
    db = resolve_generation_dir(gen_b_root) if (gen_b_root / "CURRENT.json").exists() else gen_b_root
    pa_man = pd.read_csv(da / "manifest_partitions.csv")
    pb_man = pd.read_csv(db / "manifest_partitions.csv")
    fa = sorted(pa_man.loc[pa_man["policy"] == policy, "file"].tolist())
    fb = sorted(pb_man.loc[pb_man["policy"] == policy, "file"].tolist())
    results = {}
    all_eq = (fa == fb)
    key_cols = ["snapshot_utc", "backend", "property", "qubit_a", "qubit_b"]
    for rel in sorted(set(fa) & set(fb)):
        ta = pq.read_table(da / rel).to_pandas()
        tb = pq.read_table(db / rel).to_pandas()
        r = compare_tables_semantic(ta, tb, key_cols)
        results[rel] = r
        if not r["equal"]:
            all_eq = False
    return {
        "all_equal": all_eq,
        "only_in_a": sorted(set(fa) - set(fb)),
        "only_in_b": sorted(set(fb) - set(fa)),
        "partitions": results,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description="Semantic comparison of two v2 calibration archive generations.")
    ap.add_argument("--archive-a", required=True, type=Path)
    ap.add_argument("--archive-b", required=True, type=Path)
    ap.add_argument("--policy", default="retrospective")
    args = ap.parse_args()
    rep = compare_v2_generations(args.archive_a, args.archive_b, policy=args.policy)
    print(json.dumps(rep, indent=2))
    sys.exit(0 if rep["all_equal"] else 1)


if __name__ == "__main__":
    main()
