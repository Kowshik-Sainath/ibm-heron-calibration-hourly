# Data Schema Specification (`v2.0.0`)

## Layer 0 — Upstream Source (Immutable, external)
- Hugging Face: `phanerozoic/qiskit-calibration-drift` (31 columns, 35 calibration properties).
- Pinned audited revisions: `44955b8831e2bc1765f0dbfe38c40aabccc198c5` and `dd20e3056deb71a57be16b5ca838aa8f76fb253b`.
- Excluded from derived archive: 16 environmental/space-weather columns (including `SN`, CC-BY-NC-4.0) and 4 arbitrary-unit discriminator thresholds (`measure_threshold`, `measure_2_threshold`, `measure_reset_threshold`, `measure_reset_2_threshold`).

## Layer 1 — Normalized Calibration-Event Archive (`events/<backend>/<backend>_events.parquet`)
Retains **all 31 non-threshold calibration properties**, including all 15 operation durations (`id`, `rx`, `x`, `xslow`, `sx`, `rz`, `cz`, `rzz`, `readout`, `measure`, `measure_2`, `reset`, `reset_2`, `measure_reset`, `measure_reset_2`).

| Column | Arrow Type | Meaning |
|---|---|---|
| `backend` | `string` | IBM backend identifier |
| `property_family` | `string` | Original upstream family (`rz_error` vs `rz_gate_error` preserved) |
| `property` | `string` | Canonical IBM API property name (31 retained) |
| `scope` | `string` | `qubit`, `gate1q`, or `gate2q` |
| `qubit_a`, `qubit_b` | `int16` | Qubit index (`qubit_b = -1` for 1Q properties) |
| `raw_value`, `raw_unit` | `float64`, `string` | Untouched upstream value and declared unit string |
| `normalized_value`, `normalized_unit` | `float64`, `string` | Standardized `ns` or `fraction` (`NaN` if ambiguous/invalid) |
| `conversion_rule` | `string` | Exact normalization rule ID applied |
| `calibrated_time` | `timestamp[us, tz=UTC]` | IBM published freshness timestamp |
| `observed_time`, `first_observed_time` | `timestamp[us, tz=UTC]` | Poller observation time (earliest across replicas) |
| `available_time` | `timestamp[us, tz=UTC]` | `max(calibrated_time, first_observed_time)` (collector-causal bound) |
| `snapshot_update_time` | `timestamp[us, tz=UTC]` | Upstream `last_update_date` (`null` on `ibm_torino`) |
| `is_new_measurement` | `bool` | Retained for provenance; **never** used to drop events |
| `upstream_is_failure_ceiling` | `bool` | Original upstream ceiling boolean |
| `ceiling_class` | `string` | `none`, `near_ceiling_ge_999`, `exact_1_readout_prob`, `exact_1_gate_ceiling`, `gate_ge_999_ceiling` |
| `quality_status` | `string` | `ok`, `warning`, `ceiling`, `ambiguous_unit`, `invalid` |
| `quality_flags` | `string` | Data-quality & staleness flags (separate from heuristics!) |
| `physics_flags` | `string` | Physical-model constraint flags (`t2_gt_2t1`, `t12_out_of_range`) |
| `heuristic_flags` | `string` | Diagnostic heuristics (never discard real hardware degradation!) |
| `source_revision` | `string` | Pinned Hugging Face commit SHA |

## Layer 2 — Hourly Hardware-State Archive (`<backend>/<backend>_YYYY-MM.parquet`)
Fixed **19-property IBM-parity schema** with `snapshot_utc: timestamp[us, tz=UTC]`, `policy` (`retrospective` | `causal`), `age_hours: float64`, preserved `first_observed_time` & `available_time`, separated `quality_flags` / `physics_flags` / `heuristic_flags`, and `source_revision`.

Use **Layer 1 (events)** for statistical estimation, drift fitting, and exact-timestamp readout triples. Use **Layer 2 (hourly)** for time-indexed hardware states and simulator replay.

## Separated Manifests
- `manifest_partitions.csv`: per-file snapshot counts, status totals, byte sizes, SHA-256, `schema_version`, `source_revision`, `generation_id`, `policy`.
- `manifest_backends.csv`: per-backend event-level statistics (never repeated across monthly rows).
- `adjustments.parquet`: value-aware provenance log (`old_value`, `new_value`, `raw_unit`, `normalized_unit`, `reason`, `source_revision`, `generation_id`).
