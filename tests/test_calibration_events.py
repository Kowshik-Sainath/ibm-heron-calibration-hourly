"""Tests for normalized 31-property event layer, ceilings, duplicates, and conflicts."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from calibration_pipeline.events import build_normalized_events  # noqa: E402
from calibration_pipeline import schema as S  # noqa: E402


def _raw_row(**kw) -> dict:
    base = {
        "backend": "ibm_fez",
        "property_family": kw.get("property", "sx_gate_error"),
        "property": "sx_gate_error",
        "qubit_a": 0,
        "qubit_b": float("nan"),
        "value": 0.0005,
        "unit": "",
        "scope": "gate1q",
        "is_failure_ceiling": False,
        "observed_time": "2026-12-18T10:30:00Z",
        "calibrated_time": "2026-12-18T10:00:00Z",
        "snapshot_update_time": "2026-12-18T10:25:00Z",
        "is_new_measurement": True,
    }
    base.update(kw)
    return base


class TestCalibrationEvents(unittest.TestCase):
    def test_retains_31_non_threshold_properties_and_excludes_thresholds(self) -> None:
        self.assertEqual(len(S.EVENT_PROPS), 31)
        self.assertEqual(len(S.EXCLUDED_THRESHOLD_PROPS), 4)
        rows = [
            _raw_row(property="reset_gate_length", value=1600.0, unit="ns", scope="gate1q"),
            _raw_row(property="rzz_gate_length", value=100.0, unit="ns", scope="gate2q", qubit_a=0, qubit_b=1.0),
            _raw_row(property="measure_threshold", value=-1.2e8, unit="", scope="gate1q"),
        ]
        ev_tbl, _, stats = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")
        df = ev_tbl.to_pandas()
        self.assertEqual(set(df["property"]), {"reset_gate_length", "rzz_gate_length"})
        self.assertEqual(stats["dedup_events"], 2)

    def test_dedup_keeps_first_observed_and_rejects_conflicts(self) -> None:
        rows = [
            _raw_row(observed_time="2026-12-18T12:00:00Z", value=0.001, is_new_measurement=False),
            _raw_row(observed_time="2026-12-18T10:30:00Z", value=0.001, is_new_measurement=False),
        ]
        ev_tbl, _, stats = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")
        df = ev_tbl.to_pandas()
        self.assertEqual(len(df), 1)
        self.assertEqual(stats["dup_rows_dropped"], 1)
        self.assertEqual(df["first_observed_time"].iloc[0], pd.Timestamp("2026-12-18T10:30:00Z"))
        self.assertFalse(bool(df["is_new_measurement"].iloc[0]))  # kept even when False!

        conflict = [
            _raw_row(observed_time="2026-12-18T10:30:00Z", value=0.001),
            _raw_row(observed_time="2026-12-18T11:00:00Z", value=0.002),
        ]
        with self.assertRaises(ValueError):
            build_normalized_events(pd.DataFrame(conflict), "ibm_fez", "rev1")

    def test_multiple_events_within_same_hour_retained(self) -> None:
        rows = [
            _raw_row(calibrated_time="2026-12-18T10:05:00Z", observed_time="2026-12-18T10:30:00Z", value=0.001),
            _raw_row(calibrated_time="2026-12-18T10:25:00Z", observed_time="2026-12-18T10:30:00Z", value=0.002),
            _raw_row(calibrated_time="2026-12-18T10:50:00Z", observed_time="2026-12-18T11:00:00Z", value=0.003),
        ]
        ev_tbl, _, _ = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")
        self.assertEqual(ev_tbl.num_rows, 3)

    def test_readout_exact_1_and_near_ceiling_separated_from_gate_ceiling(self) -> None:
        rows = [
            _raw_row(property="prob_meas0_prep1", value=1.0, scope="qubit", is_failure_ceiling=False, qubit_a=10),
            _raw_row(property="prob_meas0_prep1", value=0.99951171875, scope="qubit", is_failure_ceiling=False, qubit_a=11),
            _raw_row(property="cz_gate_error", value=1.0, scope="gate2q", qubit_a=0, qubit_b=1.0, is_failure_ceiling=True),
        ]
        ev_tbl, _, stats = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")
        df = ev_tbl.to_pandas().set_index(["property", "qubit_a"])
        r_eq1 = df.loc[("prob_meas0_prep1", 10)]
        r_near = df.loc[("prob_meas0_prep1", 11)]
        r_cz = df.loc[("cz_gate_error", 0)]

        self.assertEqual(r_eq1["ceiling_class"], "exact_1_readout_prob")
        self.assertAlmostEqual(r_eq1["normalized_value"], 1.0)
        self.assertIn("ceiling_upstream_disagree", r_eq1["quality_flags"])
        self.assertEqual(r_near["ceiling_class"], "near_ceiling_ge_999")
        self.assertAlmostEqual(r_near["normalized_value"], 0.99951171875)
        self.assertEqual(r_cz["ceiling_class"], "exact_1_gate_ceiling")
        self.assertEqual(r_cz["quality_status"], "ceiling")
        self.assertEqual(stats["ro_exact_1_events"], 1)
        self.assertEqual(stats["ro_near_ceiling_events"], 1)
        self.assertEqual(stats["gate_ceiling_events"], 1)
        self.assertEqual(stats["ceiling_upstream_disagree"], 2)


if __name__ == "__main__":
    unittest.main()
