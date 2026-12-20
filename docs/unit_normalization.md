# Unit Normalization Policy (`v2.0.0`)

Implemented in [`calibration_pipeline/units.py`](../calibration_pipeline/units.py) and exported into every generation as `unit_policy.json`.

## Rules
1. Always inspect the explicitly declared upstream `unit` column first.
2. Ordinary declared-unit conversions to standard nanoseconds (`ns`): `s`/`sec`/`seconds` → `×1e9`, `ms` → `×1e6`, `us`/`µs` → `×1e3`, `ns` → `×1`, `ps` → `×1e-3`.
3. Dimensionless error/probability properties must have empty declared unit and lie in `[0, 1]`. Unexpected labels (e.g. `%`) are flagged `ambiguous_unit`, never guessed.
4. Negative or non-finite time/length values (and `T1`/`T2 == 0`) are flagged `invalid_time_value` (`normalized_value = NaN`).

## Versioned Exception Registry (`UNIT_CORRECTION_REGISTRY`)

| `rule_id` | Properties | Backends | `observed_time` Window | Declared → Inferred | Factor | Upper Bound | Evidence | Status |
|---|---|---|---|---|---:|---:|---|---|
| `t12_sec_labeled_us_pre_2026_05_08` | `T1`, `T2` | `ibm_fez`, `ibm_kingston`, `ibm_marrakesh`, `ibm_torino` | `2026-01-31` .. `2026-05-08` UTC | `us` → `s` | `1e9` | `< 0.001` | `81,072` rows (`2.73e-6..6.96e-4`); clean `821×` gap to `min(us regime)=0.5714 us` (`marrakesh q103`) | `verified_empirical_distribution_pending_pre_may_ibm_csv` |

**Future-regime safeguard:** Any `T1`/`T2` row labeled `us` with value `< 0.001` *outside* the verified window, OR inside `[0.001, 0.5)`, is flagged `ambiguous_unit_t12_us_out_of_regime` (`normalized_value = NaN`) instead of guessing.
