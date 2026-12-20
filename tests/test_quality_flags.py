"""Tests for ISS-01 row-order invariance, flag separation, T2>2T1, and causal anomalies."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from calibration_pipeline.anomaly import compute_causal_trailing_mad_z  # noqa: E402
from calibration_pipeline.events import build_normalized_events  # noqa: E402
from calibration_pipeline.snapshots import snapshot  # noqa: E402


def _r(prop, qa, qb, ct, val, unit="", scope="gate1q"):
    return {
        "backend": "ibm_fez",
        "property_family": prop,
        "property": prop,
        "qubit_a": qa,
        "qubit_b": qb,
        "value": val,
        "unit": unit,
        "scope": scope,
        "is_failure_ceiling": False,
        "observed_time": ct,
        "calibrated_time": ct,
        "snapshot_update_time": ct,
        "is_new_measurement": True,
    }


class TestQualityFlags(unittest.TestCase):
    def test_row_order_invariance_and_no_iss01_misalignment(self) -> None:
        base_rows = [
            _r("cz_gate_error", 0, 1.0, "2026-12-18T10:00:00Z", 0.08, scope="gate2q"),      # >0.05 but <=0.20 (NOT high_1q, NOT high_2q!)
            _r("cz_gate_error", 1, 2.0, "2026-12-18T10:00:00Z", 0.35, scope="gate2q"),      # high_err_2q_gate ONLY
            _r("sx_gate_error", 0, float("nan"), "2026-12-18T10:00:00Z", 0.12),              # high_err_1q_gate ONLY
            _r("prob_meas0_prep1", 0, float("nan"), "2026-12-18T10:00:00Z", 0.60, scope="qubit"),  # high_ro_flip_gt_05 ONLY
            _r("prob_meas1_prep0", 0, float("nan"), "2026-12-18T10:00:00Z", 0.08, scope="qubit"),  # NOT high_err_1q_gate!
            _r("readout_error", 0, float("nan"), "2026-12-18T10:00:00Z", 0.34, scope="qubit"),     # high_ro_err_gt_25 ONLY
            _r("T1", 0, float("nan"), "2026-12-18T10:00:00Z", 20.0, unit="us", scope="qubit"),
            _r("T2", 0, float("nan"), "2026-12-18T10:00:00Z", 80.0, unit="us", scope="qubit"),     # T2 > 2*T1
        ]
        df_ref = build_normalized_events(pd.DataFrame(base_rows), "ibm_fez", "rev1")[0].to_pandas()
        key_cols = ["property", "qubit_a", "qubit_b", "calibrated_time"]
        df_ref = df_ref.sort_values(key_cols).reset_index(drop=True)

        rng = np.random.default_rng(42)
        for _ in range(5):
            perm = rng.permutation(len(base_rows))
            shuffled = [base_rows[i] for i in perm]
            df_shuf = build_normalized_events(pd.DataFrame(shuffled), "ibm_fez", "rev1")[0].to_pandas()
            df_shuf = df_shuf.sort_values(key_cols).reset_index(drop=True)
            pd.testing.assert_frame_equal(df_ref, df_shuf)

        # Verify exact semantic flag assignment
        idx = df_ref.set_index(["property", "qubit_a", "qubit_b"])
        self.assertEqual(idx.loc[("cz_gate_error", 0, 1), "heuristic_flags"], "")
        self.assertEqual(idx.loc[("cz_gate_error", 1, 2), "heuristic_flags"], "high_err_2q_gate")
        self.assertEqual(idx.loc[("sx_gate_error", 0, -1), "heuristic_flags"], "high_err_1q_gate")
        self.assertEqual(idx.loc[("prob_meas0_prep1", 0, -1), "heuristic_flags"], "high_ro_flip_gt_05|ro_off_8192_grid")
        self.assertEqual(idx.loc[("prob_meas1_prep0", 0, -1), "heuristic_flags"], "ro_off_8192_grid")
        self.assertEqual(idx.loc[("readout_error", 0, -1), "heuristic_flags"], "high_ro_err_gt_25|ro_off_8192_grid")

        # T2 > 2*T1 flagged at snapshot level WITHOUT overwriting T2!
        s = snapshot(df_ref, "ibm_fez", "2026-12-18T11:00:00Z", policy="retrospective")
        t2_row = s[(s["property"] == "T2") & (s["qubit_a"] == 0)].iloc[0]
        self.assertAlmostEqual(t2_row["value"], 80_000.0)
        self.assertIn("t2_gt_2t1", t2_row["physics_flags"])

    def test_causal_trailing_mad_z_no_future_leak_and_zero_mad(self) -> None:
        # 12 baseline T1 events followed by a sudden TLS drop (day 13), then a future spike (day 14)
        rows = []
        for d in range(1, 13):
            ct = f"2026-12-{d:02d}T10:00:00Z"
            val = 100.0 + (d % 3) * 2.0  # slight variation -> nonzero MAD
            rows.append(_r("T1", 0, float("nan"), ct, val, unit="us", scope="qubit"))
        rows.append(_r("T1", 0, float("nan"), "2026-12-13T10:00:00Z", 15.0, unit="us", scope="qubit"))  # sharp drop
        ev13 = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")[0].to_pandas()
        a13 = compute_causal_trailing_mad_z(ev13, window_days=30, min_samples=10, include_self=False)
        self.assertTrue(bool(a13.iloc[-1]["trailing_is_outlier"]))
        self.assertEqual(a13.iloc[0]["trailing_status"], "insufficient_history")

        # Adding a huge future spike on day 14 MUST NOT change day 13's causal score!
        rows.append(_r("T1", 0, float("nan"), "2026-12-14T10:00:00Z", 500.0, unit="us", scope="qubit"))
        ev14 = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")[0].to_pandas()
        a14 = compute_causal_trailing_mad_z(ev14, window_days=30, min_samples=10, include_self=False)
        self.assertAlmostEqual(
            float(a13.loc[a13.index[-1], "trailing_robust_z"]),
            float(a14.loc[ev14["calibrated_time"] == pd.Timestamp("2026-12-13T10:00:00Z"), "trailing_robust_z"].iloc[0]),
            places=12,
        )

        # Constant series -> zero_mad handled explicitly without division by zero
        c_rows = [_r("T1", 1, float("nan"), f"2026-12-{d:02d}T10:00:00Z", 100.0, unit="us", scope="qubit") for d in range(1, 13)]
        evc = build_normalized_events(pd.DataFrame(c_rows), "ibm_fez", "rev1")[0].to_pandas()
        ac = compute_causal_trailing_mad_z(evc, window_days=30, min_samples=10, include_self=False)
        self.assertEqual(ac.iloc[-1]["trailing_status"], "zero_mad")
        self.assertFalse(bool(ac.iloc[-1]["trailing_is_outlier"]))

    def test_iss18_ro_summary_ceiling_not_flagged_as_high_ro_err(self) -> None:
        rows = [
            _r("measure_2_gate_error", 0, float("nan"), "2026-12-18T10:00:00Z", 0.35),       # valid high -> flagged
            _r("measure_2_gate_error", 1, float("nan"), "2026-12-18T10:00:00Z", 1.0),        # ceiling -> NOT high_ro_err_gt_25
            _r("prob_meas0_prep1", 2, float("nan"), "2026-12-18T10:00:00Z", 1.0, scope="qubit"),            # exact-1 readout preserved
            _r("prob_meas1_prep0", 3, float("nan"), "2026-12-18T10:00:00Z", 0.99951171875, scope="qubit"),  # near-ceiling preserved
            _r("sx_gate_error", 4, float("nan"), "2026-12-18T10:00:00Z", 0.0005),            # ordinary 1Q
            _r("cz_gate_error", 4, 5.0, "2026-12-18T10:00:00Z", 0.003, scope="gate2q"),      # ordinary 2Q
        ]
        ev = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")[0].to_pandas()
        idx = ev.set_index(["property", "qubit_a"])

        self.assertIn("high_ro_err_gt_25", idx.loc[("measure_2_gate_error", 0), "heuristic_flags"])
        self.assertEqual(idx.loc[("measure_2_gate_error", 0), "quality_status"], "ok")

        self.assertEqual(idx.loc[("measure_2_gate_error", 1), "quality_status"], "ceiling")
        self.assertNotIn("high_ro_err_gt_25", idx.loc[("measure_2_gate_error", 1), "heuristic_flags"])

        self.assertAlmostEqual(idx.loc[("prob_meas0_prep1", 2), "normalized_value"], 1.0)
        self.assertIn("high_ro_flip_gt_05", idx.loc[("prob_meas0_prep1", 2), "heuristic_flags"])
        self.assertEqual(idx.loc[("prob_meas0_prep1", 2), "ceiling_class"], "exact_1_readout_prob")

        self.assertAlmostEqual(idx.loc[("prob_meas1_prep0", 3), "normalized_value"], 0.99951171875)
        self.assertIn("high_ro_flip_gt_05", idx.loc[("prob_meas1_prep0", 3), "heuristic_flags"])
        self.assertEqual(idx.loc[("prob_meas1_prep0", 3), "ceiling_class"], "near_ceiling_ge_999")

        self.assertEqual(idx.loc[("sx_gate_error", 4), "heuristic_flags"], "")
        self.assertEqual(idx.loc[("cz_gate_error", 4), "heuristic_flags"], "")


if __name__ == "__main__":
    unittest.main()
