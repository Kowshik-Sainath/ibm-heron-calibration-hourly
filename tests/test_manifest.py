"""Tests for split partition/backend manifests, value-aware adjustments dedup, and schema."""

from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import unittest

import pandas as pd
import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from build_calibration_archive import build_archive  # noqa: E402
from calibration_pipeline import schema as S  # noqa: E402
from calibration_pipeline.io_atomic import resolve_generation_dir, verify_generation_integrity  # noqa: E402
from calibration_pipeline.manifest import dedup_adjustments_table  # noqa: E402


class TestManifest(unittest.TestCase):
    def test_value_aware_adjustments_dedup_keeps_corrected_values(self) -> None:
        base = {
            "backend": ["ibm_fez", "ibm_fez"],
            "property": ["T1", "T1"],
            "qubit_a": [0, 0],
            "qubit_b": [-1, -1],
            "calibrated_time": pd.to_datetime(["2026-03-10T00:00:00Z", "2026-03-10T00:00:00Z"], utc=True),
            "field": ["value", "value"],
            "old_value": [0.0001, 0.0002],
            "new_value": [100_000.0, 200_000.0],
            "raw_unit": ["us", "us"],
            "normalized_unit": ["ns", "ns"],
            "reason": ["t12_sec_labeled_us_pre_2026_05_08", "t12_sec_labeled_us_pre_2026_05_08"],
            "source_revision": ["rev1", "rev2"],
            "generation_id": ["g1", "g2"],
        }
        t1 = pa.Table.from_pandas(pd.DataFrame(base), schema=S.ADJUSTMENTS_ARROW_SCHEMA, preserve_index=False)
        ded = dedup_adjustments_table([t1, t1])
        self.assertEqual(ded.num_rows, 2)  # distinct values preserved; exact duplicate dropped!

    def test_split_manifests_and_sha256_integrity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            raw = pd.DataFrame([
                {
                    "backend": "ibm_torino",
                    "property_family": "T1",
                    "property": "T1",
                    "qubit_a": 0,
                    "qubit_b": float("nan"),
                    "value": 0.00015,
                    "unit": "us",
                    "scope": "qubit",
                    "is_failure_ceiling": False,
                    "observed_time": pd.Timestamp("2026-03-01T00:30:00Z"),
                    "calibrated_time": pd.Timestamp("2026-03-01T00:00:00Z"),
                    "snapshot_update_time": pd.NaT,
                    "is_new_measurement": True,
                },
                {
                    "backend": "ibm_torino",
                    "property_family": "cz_error",
                    "property": "cz_gate_error",
                    "qubit_a": 0,
                    "qubit_b": 1.0,
                    "value": 0.004,
                    "unit": "",
                    "scope": "gate2q",
                    "is_failure_ceiling": False,
                    "observed_time": pd.Timestamp("2026-04-01T00:30:00Z"),
                    "calibrated_time": pd.Timestamp("2026-04-01T00:00:00Z"),
                    "snapshot_update_time": pd.NaT,
                    "is_new_measurement": True,
                },
            ])
            raw_p = root / "raw.parquet"
            raw.to_parquet(raw_p, index=False)
            arch = root / "arch"
            build_archive(raw_p, arch, "rev_test", backends=["ibm_torino"])

            gdir = resolve_generation_dir(arch)
            pman = pd.read_csv(gdir / "manifest_partitions.csv")
            bman = pd.read_csv(gdir / "manifest_backends.csv")
            self.assertEqual(len(pman), 2)
            self.assertEqual(len(bman), 1)
            self.assertEqual(int(bman.iloc[0]["dedup_events"]), 2)
            self.assertNotIn("raw_events", pman.columns)  # prevents 12x sum trap!
            ok, errs = verify_generation_integrity(arch)
            self.assertTrue(ok, msg=str(errs))


if __name__ == "__main__":
    unittest.main()
