"""Tests for revision-aware sync, historical corrections, idempotency, and crash recovery."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from build_calibration_archive import build_archive  # noqa: E402
from calibration_pipeline.io_atomic import (  # noqa: E402
    ArchiveLock,
    read_current_pointer,
    verify_generation_integrity,
)
from sync_incremental import sync_archive  # noqa: E402
from validation.compare_full_incremental import compare_v2_generations  # noqa: E402


def _make_raw(rows: list[dict], path: Path) -> Path:
    df = pd.DataFrame(rows)
    df["observed_time"] = pd.to_datetime(df["observed_time"], utc=True)
    df["calibrated_time"] = pd.to_datetime(df["calibrated_time"], utc=True)
    df["snapshot_update_time"] = pd.to_datetime(df["snapshot_update_time"], utc=True)
    df.to_parquet(path, index=False)
    return path


def _row(prop, qa, qb, ct, ot, val, unit="", scope="gate1q"):
    return {
        "backend": "ibm_torino",
        "property_family": prop,
        "property": prop,
        "qubit_a": qa,
        "qubit_b": qb,
        "value": val,
        "unit": unit,
        "scope": scope,
        "is_failure_ceiling": False,
        "observed_time": ot,
        "calibrated_time": ct,
        "snapshot_update_time": ot,
        "is_new_measurement": True,
    }


class TestIncrementalSync(unittest.TestCase):
    def test_historical_correction_propagates_across_months_and_matches_full_rebuild(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            rows_v1 = [
                _row("T1", 0, float("nan"), "2026-06-20T00:00:00Z", "2026-06-20T00:30:00Z", 100.0, unit="us", scope="qubit"),
                _row("cz_gate_error", 0, 1.0, "2026-06-20T00:00:00Z", "2026-06-20T00:30:00Z", 0.005, scope="gate2q"),
                _row("T1", 0, float("nan"), "2026-07-05T00:00:00Z", "2026-07-05T00:30:00Z", 120.0, unit="us", scope="qubit"),
                _row("T1", 0, float("nan"), "2026-08-01T00:00:00Z", "2026-08-01T00:30:00Z", 130.0, unit="us", scope="qubit"),
            ]
            # v2 modifies 2026-06-20 (>30 days earlier — FAR outside a 72h lookback!)
            rows_v2 = [dict(r) for r in rows_v1]
            rows_v2[0]["value"] = 250.0
            rows_v2.append(_row("T1", 0, float("nan"), "2026-08-02T00:00:00Z", "2026-08-02T00:30:00Z", 140.0, unit="us", scope="qubit"))

            p1 = _make_raw(rows_v1, root / "r1.parquet")
            p2 = _make_raw(rows_v2, root / "r2.parquet")

            inc_dir = root / "inc"
            full_dir = root / "full"

            build_archive(p1, inc_dir, "rev1", backends=["ibm_torino"])
            sync_res = sync_archive(p2, inc_dir, "rev2", backends=["ibm_torino"])
            self.assertEqual(sync_res["diff_summary"]["ibm_torino"]["modified"], 1)
            self.assertEqual(sync_res["diff_summary"]["ibm_torino"]["added"], 1)
            # Correction on 2026-06-20 propagates into 2026-07 until 2026-07-05!
            self.assertIn("2026-06", sync_res["rebuilt_months"]["ibm_torino"])
            self.assertIn("2026-07", sync_res["rebuilt_months"]["ibm_torino"])
            self.assertIn("2026-08", sync_res["rebuilt_months"]["ibm_torino"])

            build_archive(p2, full_dir, "rev2", backends=["ibm_torino"])
            cmp_rep = compare_v2_generations(inc_dir, full_dir, policy="retrospective")
            self.assertTrue(cmp_rep["all_equal"], msg=json.dumps(cmp_rep, indent=2))

            # Idempotency check: syncing rev2 again produces 0 changes!
            sync_res2 = sync_archive(p2, inc_dir, "rev2", backends=["ibm_torino"])
            self.assertEqual(sync_res2["diff_summary"]["ibm_torino"], {"added": 0, "deleted": 0, "modified": 0})
            ok, errs = verify_generation_integrity(inc_dir)
            self.assertTrue(ok, msg=str(errs))

    def test_interrupted_sync_leaves_previous_generation_recoverable(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            rows = [
                _row("T1", 0, float("nan"), "2026-06-20T00:00:00Z", "2026-06-20T00:30:00Z", 100.0, unit="us", scope="qubit"),
                _row("cz_gate_error", 0, 1.0, "2026-06-20T00:00:00Z", "2026-06-20T00:30:00Z", 0.005, scope="gate2q"),
            ]
            p1 = _make_raw(rows, root / "r1.parquet")
            arch = root / "arch"
            build_archive(p1, arch, "rev1", backends=["ibm_torino"])
            ptr_before = read_current_pointer(arch)

            # Simulate a conflicting bad sync -> must fail loudly and NOT flip CURRENT.json!
            bad_rows = rows + [
                _row("T1", 0, float("nan"), "2026-06-20T00:00:00Z", "2026-06-20T01:00:00Z", 999.0, unit="us", scope="qubit")
            ]
            p_bad = _make_raw(bad_rows, root / "bad.parquet")
            with self.assertRaises(ValueError):
                sync_archive(p_bad, arch, "rev_bad", backends=["ibm_torino"])

            ptr_after = read_current_pointer(arch)
            self.assertEqual(ptr_before, ptr_after)
            ok, errs = verify_generation_integrity(arch)
            self.assertTrue(ok, msg=str(errs))

            # Lock prevents concurrent writer
            with ArchiveLock(arch):
                with self.assertRaises(RuntimeError):
                    with ArchiveLock(arch):
                        pass


if __name__ == "__main__":
    unittest.main()
