# Temporal Semantics Specification

## Two Reconstruction Policies

### 1. Retrospective (`policy="retrospective"`, materialized by default)
Selects the event with the **latest `calibrated_time <= snapshot_utc`**.
- **Best for:** exploratory physical-layer profiling, historical hardware-state reconstruction, retrospective simulator replay.
- **Limitation:** leaks `15.3%–21.4%` of hourly cells whose `first_observed_time > snapshot_utc`. **Never** use retrospective snapshots as causal forecasting features!

### 2. Collector-Causal (`policy="causal"`, on-demand API / CLI / optional materialization)
Defines:
```text
available_time = max(calibrated_time, first_observed_time)
```
An event is eligible iff `available_time <= snapshot_utc`. Among eligible events, selects the event with the **maximum `calibrated_time`** (NOT maximum `available_time`).

- Prevents late-arriving older calibrations from overwriting newer already-available calibrations.
- Handles clock-skew (`first_observed_time < calibrated_time`, max `-1,055 s` on `ibm_fez`) conservatively via `max(...)`.
- Deterministic tie-breaking via stable mergesort on `(available_time, calibrated_time)`.
- **Important disclaimer:** `collector-causal` represents availability to the upstream GitHub Action poller (~30-min cadence), **not** exact live IBM Quantum API publication time.

## Readout Triple Timestamp Alignment
`readout_error`, `prob_meas0_prep1`, and `prob_meas1_prep0` each keep their own `calibrated_time`. When an hourly snapshot combines differing `calibrated_time`s across the triple, `ro_triple_mixed_ct` is set in `quality_flags`. For readout mitigation matrices, prefer exact-timestamp triples from Layer 1 (`events/`).

## Statistical Anomaly Windows (`calibration_pipeline/anomaly.py`)
Causal trailing-window MAD z-scores are kept separate from core normalization and use only `available_time` strictly inside the trailing window (configurable `window_days`, `min_samples`, `include_self=False`, explicit `zero_mad` status).
