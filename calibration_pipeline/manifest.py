"""
Manifest helpers separating partition-level (snapshot) stats from backend-level
(event) stats so backend totals can never be mistakenly summed across months.
"""

from __future__ import annotations

from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from . import schema as S
from .io_atomic import sha256_file


def build_partition_record(
    parquet_path: Path,
    rel_path: str,
    backend: str,
    month: str,
    policy: str,
    stats: dict,
    source_revision: str,
    generation_id: str,
) -> dict:
    return {
        "generation_id": generation_id,
        "source_revision": source_revision,
        "schema_version": S.SCHEMA_VERSION,
        "policy": policy,
        "backend": backend,
        "month": month,
        "file": rel_path,
        "hours": int(stats["hours"]),
        "keys_per_hour": int(stats["keys_per_hour"]),
        "rows": int(stats["rows"]),
        "ok": int(stats["ok"]),
        "warning": int(stats["warning"]),
        "ceiling": int(stats["ceiling"]),
        "missing": int(stats["missing"]),
        "ambiguous_unit": int(stats["ambiguous_unit"]),
        "invalid": int(stats["invalid"]),
        "stale_cells": int(stats["stale_cells"]),
        "t2_gt_2t1_cells": int(stats["t2_gt_2t1_cells"]),
        "ro_triple_mixed_ct_cells": int(stats["ro_triple_mixed_ct_cells"]),
        "bytes": int(parquet_path.stat().st_size),
        "sha256": sha256_file(parquet_path),
    }


def dedup_adjustments_table(tables: list[pa.Table]) -> pa.Table:
    """
    Concatenate and deduplicate adjustment logs using a VALUE-AWARE identity
    so corrected upstream values at the same (key, calibrated_time) are NEVER dropped.
    """
    non_empty = [t for t in tables if t.num_rows > 0]
    if not non_empty:
        return pa.Table.from_pydict(
            {f.name: pa.array([], type=f.type) for f in S.ADJUSTMENTS_ARROW_SCHEMA},
            schema=S.ADJUSTMENTS_ARROW_SCHEMA,
        )
    df = pa.concat_tables(non_empty).to_pandas()
    df["_old_key"] = df["old_value"].map(lambda v: "<NAN>" if pd.isna(v) else repr(float(v)))
    df["_new_key"] = df["new_value"].map(lambda v: "<NAN>" if pd.isna(v) else repr(float(v)))
    id_cols = [
        "backend", "property", "qubit_a", "qubit_b", "calibrated_time",
        "field", "_old_key", "_new_key", "reason",
    ]
    df = df.drop_duplicates(subset=id_cols, keep="first").drop(columns=["_old_key", "_new_key"])
    df = df.sort_values(["backend", "property", "qubit_a", "qubit_b", "calibrated_time", "reason"], kind="mergesort").reset_index(drop=True)
    return pa.Table.from_pandas(df, schema=S.ADJUSTMENTS_ARROW_SCHEMA, preserve_index=False)


def recompute_partition_stats_from_disk(parquet_path: Path) -> dict:
    """Recompute exact partition statistics directly from a written Parquet file."""
    tbl = pq.read_table(
        parquet_path,
        columns=["snapshot_utc", "property", "qubit_a", "qubit_b", "status", "quality_flags", "physics_flags"],
    )
    df = tbl.to_pandas()
    st = df["status"].value_counts().to_dict()
    n_h = int(df["snapshot_utc"].nunique())
    n_rows = int(len(df))
    return {
        "hours": n_h,
        "keys_per_hour": (n_rows // n_h) if n_h else 0,
        "rows": n_rows,
        "ok": int(st.get("ok", 0)),
        "warning": int(st.get("warning", 0)),
        "ceiling": int(st.get("ceiling", 0)),
        "missing": int(st.get("missing", 0)),
        "ambiguous_unit": int(st.get("ambiguous_unit", 0)),
        "invalid": int(st.get("invalid", 0)),
        "stale_cells": int(df["quality_flags"].str.contains("stale", regex=False).sum()),
        "t2_gt_2t1_cells": int(df["physics_flags"].str.contains("t2_gt_2t1", regex=False).sum()),
        "ro_triple_mixed_ct_cells": int(df["quality_flags"].str.contains("ro_triple_mixed_ct", regex=False).sum()),
    }
