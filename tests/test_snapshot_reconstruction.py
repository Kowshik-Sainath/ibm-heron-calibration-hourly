"""Tests for retrospective vs collector-causal snapshot reconstruction & readout alignment."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from calibration_pipeline.events import build_normalized_events  # noqa: E402
from calibration_pipeline.snapshots import snapshot  # noqa: E402


def _raw(prop, qa, qb, ct, ot, val, unit="", scope="gate1q"):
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
        "observed_time": ot,
        "calibrated_time": ct,
        "snapshot_update_time": ot,
        "is_new_measurement": True,
    }


class TestSnapshotReconstruction(unittest.TestCase):
    def test_retrospective_vs_causal_delayed_observation(self) -> None:
        # Calibrated at 10:15, first observed at 12:30 -> at 11:00 retro sees it, causal must NOT!
        rows = [
            _raw("T1", 0, float("nan"), "2026-12-18T10:15:00Z", "2026-12-18T12:30:00Z", 150.0, unit="us", scope="qubit"),
            _raw("cz_gate_error", 0, 1.0, "2026-12-18T09:00:00Z", "2026-12-18T09:30:00Z", 0.005, scope="gate2q"),
        ]
        ev = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")[0].to_pandas()

        s_ret = snapshot(ev, "ibm_fez", "2026-12-18T11:00:00Z", policy="retrospective")
        s_cau = snapshot(ev, "ibm_fez", "2026-12-18T11:00:00Z", policy="causal")

        t1_ret = s_ret[(s_ret["property"] == "T1") & (s_ret["qubit_a"] == 0)].iloc[0]
        t1_cau = s_cau[(s_cau["property"] == "T1") & (s_cau["qubit_a"] == 0)].iloc[0]
        self.assertAlmostEqual(t1_ret["value"], 150_000.0)
        self.assertAlmostEqual(t1_ret["age_hours"], 0.75)
        self.assertEqual(t1_cau["status"], "missing")
        self.assertTrue(pd.isna(t1_cau["value"]))

    def test_out_of_order_late_arriving_older_event_does_not_overwrite_newer(self) -> None:
        """
        Mandatory regression test (Section 4):
          Event A: calibrated_time = 10:00, observed_time = 13:00, value = 0.008
          Event B: calibrated_time = 11:00, observed_time = 12:00, value = 0.002
        At snapshot_utc = 14:00, causal policy MUST return Event B (0.002)!
        """
        rows = [
            _raw("sx_gate_error", 5, float("nan"), "2026-12-18T10:00:00Z", "2026-12-18T13:00:00Z", 0.008),
            _raw("sx_gate_error", 5, float("nan"), "2026-12-18T11:00:00Z", "2026-12-18T12:00:00Z", 0.002),
            _raw("cz_gate_error", 5, 6.0, "2026-12-18T09:00:00Z", "2026-12-18T09:30:00Z", 0.004, scope="gate2q"),
        ]
        ev = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")[0].to_pandas()
        s12 = snapshot(ev, "ibm_fez", "2026-12-18T12:00:00Z", policy="causal")
        s14 = snapshot(ev, "ibm_fez", "2026-12-18T14:00:00Z", policy="causal")
        v12 = s12[(s12["property"] == "sx_gate_error") & (s12["qubit_a"] == 5)].iloc[0]["value"]
        v14 = s14[(s14["property"] == "sx_gate_error") & (s14["qubit_a"] == 5)].iloc[0]["value"]
        self.assertAlmostEqual(v12, 0.002)
        self.assertAlmostEqual(v14, 0.002)

    def test_clock_skew_uses_max_of_cal_and_first_observed(self) -> None:
        # Clock skew: observed 09:50 < calibrated 10:00 -> available_time = 10:00
        rows = [
            _raw("T1", 0, float("nan"), "2026-12-18T10:00:00Z", "2026-12-18T09:50:00Z", 100.0, unit="us", scope="qubit"),
            _raw("cz_gate_error", 0, 1.0, "2026-12-18T09:00:00Z", "2026-12-18T09:30:00Z", 0.004, scope="gate2q"),
        ]
        ev = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")[0].to_pandas()
        s0955 = snapshot(ev, "ibm_fez", "2026-12-18T09:55:00Z", policy="causal")
        s1000 = snapshot(ev, "ibm_fez", "2026-12-18T10:00:00Z", policy="causal")
        self.assertEqual(s0955[(s0955["property"] == "T1") & (s0955["qubit_a"] == 0)].iloc[0]["status"], "missing")
        self.assertAlmostEqual(s1000[(s1000["property"] == "T1") & (s1000["qubit_a"] == 0)].iloc[0]["value"], 100_000.0)

    def test_mixed_timestamp_readout_triple_flagged(self) -> None:
        rows = [
            _raw("readout_error", 2, float("nan"), "2026-12-18T10:00:00Z", "2026-12-18T10:30:00Z", 0.02, scope="qubit"),
            _raw("prob_meas0_prep1", 2, float("nan"), "2026-12-18T10:00:00Z", "2026-12-18T10:30:00Z", 0.03, scope="qubit"),
            _raw("prob_meas1_prep0", 2, float("nan"), "2026-12-18T11:00:00Z", "2026-12-18T11:30:00Z", 0.05, scope="qubit"),
            _raw("cz_gate_error", 2, 3.0, "2026-12-18T09:00:00Z", "2026-12-18T09:30:00Z", 0.004, scope="gate2q"),
        ]
        ev = build_normalized_events(pd.DataFrame(rows), "ibm_fez", "rev1")[0].to_pandas()
        s = snapshot(ev, "ibm_fez", "2026-12-18T12:00:00Z", policy="retrospective")
        ro = s[(s["property"] == "readout_error") & (s["qubit_a"] == 2)].iloc[0]
        self.assertIn("ro_triple_mixed_ct", ro["quality_flags"])


if __name__ == "__main__":
    unittest.main()
