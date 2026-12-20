"""Tests for backward-compatible CSV export and honest Unknown operational status."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from calibration_pipeline.events import build_normalized_events  # noqa: E402
from calibration_pipeline.snapshots import snapshot  # noqa: E402
from export_csv import to_wide_ibm_csv  # noqa: E402


class TestExportCSV(unittest.TestCase):
    def test_wide_export_defaults_operational_unknown_and_uses_backend_qubits(self) -> None:
        rows = [
            {
                "backend": "ibm_torino",
                "property_family": "T1",
                "property": "T1",
                "qubit_a": 0,
                "qubit_b": float("nan"),
                "value": 120.0,
                "unit": "us",
                "scope": "qubit",
                "is_failure_ceiling": False,
                "observed_time": "2026-03-10T10:30:00Z",
                "calibrated_time": "2026-03-10T10:00:00Z",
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
                "observed_time": "2026-03-10T10:30:00Z",
                "calibrated_time": "2026-03-10T10:00:00Z",
                "snapshot_update_time": pd.NaT,
                "is_new_measurement": True,
            },
        ]
        ev = build_normalized_events(pd.DataFrame(rows), "ibm_torino", "rev1")[0].to_pandas()
        snap = snapshot(ev, "ibm_torino", "2026-03-10T11:00:00Z", policy="retrospective")
        wide_ns = to_wide_ibm_csv(snap, backend="ibm_torino", t12_unit="ns")
        wide_us = to_wide_ibm_csv(snap, backend="ibm_torino", t12_unit="us")

        self.assertEqual(len(wide_ns), 133)  # authoritative ibm_torino qubit count!
        self.assertEqual(len(wide_ns.columns), 21)
        self.assertTrue((wide_ns["Operational"] == "Unknown").all())
        self.assertEqual(wide_ns.iloc[0]["T1 (ns)"], "120000")
        self.assertEqual(wide_us.iloc[0]["T1 (us)"], "120")
        self.assertEqual(wide_ns.iloc[0]["CZ error"], "1:0.004")

        # External operational map overrides Unknown cleanly
        wide_op = to_wide_ibm_csv(snap, backend="ibm_torino", operational_map={0: "Yes", 1: "No"})
        self.assertEqual(wide_op.iloc[0]["Operational"], "Yes")
        self.assertEqual(wide_op.iloc[1]["Operational"], "No")
        self.assertEqual(wide_op.iloc[2]["Operational"], "Unknown")


if __name__ == "__main__":
    unittest.main()
