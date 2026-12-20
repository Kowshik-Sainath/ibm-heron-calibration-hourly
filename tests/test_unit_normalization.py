"""Tests for versioned unit-normalization rules and ambiguity handling."""

from __future__ import annotations

import math
from pathlib import Path
import sys
import unittest

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from calibration_pipeline.units import normalize_units  # noqa: E402


def _df(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows)


class TestUnitNormalization(unittest.TestCase):
    def test_pre_may_seconds_labeled_us_converted_to_ns(self) -> None:
        df = _df([
            {"property": "T1", "value": 0.000150, "unit": "us", "observed_time": "2026-03-10T00:00:00Z"},
            {"property": "T2", "value": 0.000085, "unit": "us", "observed_time": "2026-04-01T00:00:00Z"},
        ])
        nv, nu, rule, amb = normalize_units(df, "ibm_fez")
        self.assertAlmostEqual(nv[0], 150_000.0)
        self.assertAlmostEqual(nv[1], 85_000.0)
        self.assertEqual(list(nu), ["ns", "ns"])
        self.assertEqual(list(rule), ["t12_sec_labeled_us_pre_2026_05_08"] * 2)
        self.assertFalse(amb.any())

    def test_microseconds_to_nanoseconds(self) -> None:
        df = _df([
            {"property": "T1", "value": 120.5, "unit": "us", "observed_time": "2026-12-18T00:00:00Z"},
            {"property": "T2", "value": 0.5714, "unit": "us", "observed_time": "2026-10-20T09:41:52Z"},
        ])
        nv, nu, rule, amb = normalize_units(df, "ibm_marrakesh")
        self.assertAlmostEqual(nv[0], 120_500.0)
        self.assertAlmostEqual(nv[1], 571.4)
        self.assertEqual(list(rule), ["declared_us_to_ns", "declared_us_to_ns"])
        self.assertFalse(amb.any())

    def test_declared_s_ms_ns_conversions(self) -> None:
        df = _df([
            {"property": "T1", "value": 0.0002, "unit": "s", "observed_time": "2026-12-18T00:00:00Z"},
            {"property": "T2", "value": 0.15, "unit": "ms", "observed_time": "2026-12-18T00:00:00Z"},
            {"property": "cz_gate_length", "value": 68.0, "unit": "ns", "observed_time": "2026-12-18T00:00:00Z"},
            {"property": "reset_gate_length", "value": 2.0, "unit": "us", "observed_time": "2026-12-18T00:00:00Z"},
        ])
        nv, nu, rule, amb = normalize_units(df, "ibm_fez")
        self.assertAlmostEqual(nv[0], 200_000.0)
        self.assertAlmostEqual(nv[1], 150_000.0)
        self.assertAlmostEqual(nv[2], 68.0)
        self.assertAlmostEqual(nv[3], 2_000.0)
        self.assertEqual(list(nu), ["ns"] * 4)
        self.assertFalse(amb.any())

    def test_future_small_t1_labeled_us_flagged_ambiguous_not_guessed(self) -> None:
        # Outside pre-2026-05-08 registry window: must NOT silently apply historical exception!
        df = _df([
            {"property": "T1", "value": 0.0002, "unit": "us", "observed_time": "2027-01-15T00:00:00Z"},
            {"property": "T2", "value": 0.05, "unit": "us", "observed_time": "2026-12-18T00:00:00Z"},
        ])
        nv, _, rule, amb = normalize_units(df, "ibm_fez")
        self.assertTrue(math.isnan(nv[0]))
        self.assertTrue(math.isnan(nv[1]))
        self.assertTrue(amb.all())
        self.assertEqual(rule[0], "ambiguous_unit_t12_us_out_of_regime")
        self.assertEqual(rule[1], "ambiguous_unit_t12_us_out_of_regime")

    def test_unknown_unit_and_invalid_numeric_values(self) -> None:
        df = _df([
            {"property": "cz_gate_length", "value": 68.0, "unit": "furlongs", "observed_time": "2026-12-18T00:00:00Z"},
            {"property": "T1", "value": -5.0, "unit": "us", "observed_time": "2026-12-18T00:00:00Z"},
            {"property": "T1", "value": float("inf"), "unit": "us", "observed_time": "2026-12-18T00:00:00Z"},
            {"property": "sx_gate_error", "value": 1.2, "unit": "", "observed_time": "2026-12-18T00:00:00Z"},
            {"property": "sx_gate_error", "value": 0.01, "unit": "%", "observed_time": "2026-12-18T00:00:00Z"},
        ])
        nv, _, rule, amb = normalize_units(df, "ibm_fez")
        self.assertTrue(amb.all())
        self.assertTrue(all(math.isnan(x) for x in nv))
        self.assertEqual(rule[0], "ambiguous_unit")
        self.assertEqual(rule[1], "invalid_time_value")
        self.assertEqual(rule[2], "invalid_time_value")
        self.assertEqual(rule[3], "invalid_probability_range")
        self.assertEqual(rule[4], "ambiguous_unit_prob_unexpected_label")


if __name__ == "__main__":
    unittest.main()
