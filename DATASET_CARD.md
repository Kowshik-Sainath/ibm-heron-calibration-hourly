---
license: cc-by-4.0
task_categories:
  - time-series-forecasting
  - tabular-classification
tags:
  - quantum-computing
  - ibm-quantum
  - ibm-heron
  - calibration
  - qec
  - noise-modeling
  - drift-analysis
---

# IBM Heron Calibration Archive (`v2`) — Dataset Card

> **Publication status:** **DRAFT — NOT YET PUBLISHED.** Confirm project-publication permission and upstream attribution/licensing compliance before uploading to Hugging Face or approved research storage.

## Summary
Derived calibration-event and hourly hardware-state Parquet archive built from [`phanerozoic/qiskit-calibration-drift`](https://huggingface.co/datasets/phanerozoic/qiskit-calibration-drift) (pinned commit `dd20e3056deb71a57be16b5ca838aa8f76fb253b`, raw SHA-256 `cfb7a49446f390c34f63e75be1f393aee74a21b72e4b204adf21cb8d58b8b032`).

- **Layer 1 (Normalized Calibration Events):** `32,774,914` unique deduplicated events across **31 non-threshold calibration properties** (`ibm_fez`: `31`, `ibm_kingston`: `31`, `ibm_marrakesh`: `31`, `ibm_torino`: `7` properties available in the archived upstream dataset). Preserves all 15 operation durations, raw values, raw units, normalized values (`ns` / `fraction`), conversion rules, calibration/observation/availability timestamps, upstream failure-ceiling indicators, and separated quality/physics/heuristic flags.
- **Layer 2 (Retrospective Hourly Hardware States):** `86,401,912` rows (`40` monthly Parquet files, fixed 19-property IBM-parity schema). **Hourly snapshots are reconstructed states — NOT independent experimental measurements.** Use Layer 1 for statistical inference, drift estimation, and exact-`calibrated_time` readout triples.
- **Collector-Causal Mode:** Supported on demand via `calibration_pipeline.snapshots.snapshot(..., policy="causal")` (`available_time = max(calibrated_time, first_observed_time) <= snapshot_utc`, selecting maximum `calibrated_time` among eligible events). Collector-relative availability reflects the upstream 30-min GitHub Action poller, **not** actual IBM API publication time.

## Excluded Data & Licensing
- **Excluded:** 4 arbitrary-unit discriminator thresholds (`measure_*_threshold`) and all 16 environmental/space-weather columns (specifically excluding `SN`, which carries a CC-BY-NC-4.0 restriction upstream).
- **Data license:** **CC-BY-4.0** (same as upstream non-`SN` columns). Repository software/scripts/tests/docs are licensed separately under the **MIT License**; the software license does not override the upstream data license.
- **Attribution:**
  > Calibration data derived from `phanerozoic/qiskit-calibration-drift` (commit `dd20e3056deb71a57be16b5ca838aa8f76fb253b`, CC-BY-4.0), collected from IBM Quantum `backend.properties()` via Qiskit Runtime (`github.com/CharlesCNorton/qiskit-calibration-drift`). Normalized to `ns` / `fraction` with versioned transformation provenance and separated quality/physics/heuristic flags.

## Known Scientific Limitations
- Calibration-derived parameters are **not** an exact characterization of IBM Quantum hardware noise (no crosstalk, leakage, coherent errors, correlated bursts, non-Markovian 1/f noise, `reset_error`, operational status, authoritative `backend.target`, or syndrome data).
- Pre-`2026-05-08` `T1`/`T2` seconds-labeled-`"us"` correction (`81,072` rows) is supported by an `821×` empirical separation but lacks an independent pre-May IBM web CSV reference.
- Independent IBM reference comparison covers 1 backend × 1 timestamp (`ibm_fez`, `2026-12-18 09:00 UTC`: `3,494 / 3,494` matched, `extra = 1` stale `q72 T2`).
- Gate-ceiling failure rates must use **property-specific denominators** (never divide gate ceilings by all calibration events). Readout flip `1.0` and `[0.999, 1.0)` values are preserved numerically rather than masked.
- Missing upstream properties for a backend (e.g., `ibm_torino` having 7 available properties in the archived upstream dataset) do **not** imply unsupported hardware capabilities.
