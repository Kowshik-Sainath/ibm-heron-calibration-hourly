# `ibm-heron-calibration-hourly` — IBM Heron Calibration Archive & `v2` Pipeline

Scientifically validated, fixed-schema calibration-event and hourly hardware-state pipeline derived from [`phanerozoic/qiskit-calibration-drift`](https://huggingface.co/datasets/phanerozoic/qiskit-calibration-drift), built for physical-layer superconducting qubit error profiling, drift analysis, and calibration-derived Qiskit Aer / Stim noise-model foundations (MeitY-funded *Quantum Error Correction Appliance using Rudra Server* internship project).

> **Important:** This repository provides **calibration-derived hardware parameters**, **not** an exact characterization of IBM Quantum hardware noise. Effects such as crosstalk, leakage, coherent rotation errors, correlated bursts, non-Markovian 1/f noise, operational status, and syndrome data are absent from the upstream source. **Hourly snapshots are NOT independent calibration measurements** — use Layer 1 (events) for statistical inference and drift fitting.

---

## 1. Provenance & Pinned Source Revision

- **Upstream dataset:** `phanerozoic/qiskit-calibration-drift` ([collector source](https://github.com/CharlesCNorton/qiskit-calibration-drift))
- **Pinned `v2` source revision:** `dd20e3056deb71a57be16b5ca838aa8f76fb253b` (`40,195,678` rows, `31` columns, `123,744,145` bytes, SHA-256 `cfb7a49446f390c34f63e75be1f393aee74a21b72e4b204adf21cb8d58b8b032`)
- **Initial `v1` archive revision:** `44955b8831e2bc1765f0dbfe38c40aabccc198c5` (legacy `v1` monthly Parquets remain preserved on disk; **`v1` flag columns contain `ISS-01` misalignments — use `v2` for research!**)
- **Backends covered:** `ibm_fez`, `ibm_kingston`, `ibm_marrakesh` (Heron r2, 156 qubits) and `ibm_torino` (Heron r1, 133 qubits, retired 2026-04-27)

---

## 2. Repository Layout & Layered Architecture (`v2`)

**This repository publishes the complete validated `v2` dataset directly in the active root directories** (`gen_20261220T065824Z_73c71af6`, `358.80 MB` / `342.18 MiB` across `45` Parquet files — every individual file is under GitHub's `100 MiB` limit, so **no Git LFS is required**). Legacy `v1` Parquet files have been replaced in place and remain recoverable via Git commit `5b00a02`.

See [docs/data_schema.md](docs/data_schema.md) for full column types.

| Layer | Repository Location | Size / Rows | Properties | Purpose |
|---|---|---|---|---|
| **Layer 0 — Raw** | External (`train-*.parquet`, immutable) | `123.74 MB` / `40,195,678` rows | `35` IBM props + `16` weather cols | Immutable upstream source |
| **Layer 1 — Normalized Events** | `events/<backend>/<backend>_events.parquet` | `231.42 MB` / **`32,774,914` events** | **31 non-threshold IBM props** (all 15 durations retained!) | Statistical inference, drift fitting, exact-`calibrated_time` readout triples, sub-hour CZ/SX events |
| **Layer 2 — Hourly Snapshots** | `<backend>/<backend>_YYYY-MM.parquet` (`40` files) | `118.46 MB` / **`86,401,912` rows** | **19 IBM-parity props** (`ns` / `fraction`) | Time-indexed hardware states & simulator replay (`retrospective` published; `causal` on-demand via API/CLI) |
| **Audit & Manifests** | `adjustments.parquet` (`8.92 MB`, `1,286,922` rows), `manifest_partitions.csv`, `manifest_backends.csv`, `validation_manifest.csv`, `unit_policy.json`, `generation.json`, `sync_state.json` | — | — | SHA-256 verification, value-aware provenance |

*(Excluded from `v2`: 4 arbitrary-unit discriminator thresholds `measure_*_threshold` and all 16 environmental/space-weather columns, specifically excluding `SN` which is CC-BY-NC-4.0. Note: `csv_exports/` contains illustrative CSV exports from earlier inspection; regenerate fresh `v2` CSVs anytime with `export_csv.py`.)*

### Quick Load (No Git LFS Required)

```python
import pandas as pd

# Layer 1: normalized calibration events (recommended for statistics & drift analysis)
ev = pd.read_parquet("events/ibm_fez/ibm_fez_events.parquet")

# Layer 2: reconstructed retrospective hourly hardware states
hr = pd.read_parquet("ibm_fez/ibm_fez_2026-12.parquet")

# On-demand collector-causal snapshot from Layer 1 events
from calibration_pipeline.snapshots import snapshot
causal_snap = snapshot(ev, backend="ibm_fez", timestamp_utc="2026-12-18T09:00:00Z", policy="causal")
```

---

## 3. Temporal Semantics (`retrospective` vs `collector-causal`)

See [docs/temporal_semantics.md](docs/temporal_semantics.md).

- **`retrospective` (materialized by default):** selects the event with the latest `calibrated_time <= snapshot_utc`. Suitable for exploratory physical-layer profiling and historical state replay. **Not safe for causal forecasting** (`15.3%–21.4%` of hourly cells have `first_observed_time > snapshot_utc`).
- **`causal` (collector-causal, on-demand via API/CLI):** defines `available_time = max(calibrated_time, first_observed_time)` and selects the event with the **maximum `calibrated_time`** among eligible events with `available_time <= snapshot_utc`. Late-arriving older calibrations never overwrite newer eligible calibrations. Reflects upstream 30-min GitHub Action poller availability — **not** exact live IBM API publication time.

---

## 4. Scientific Policies & Quality Categories

- **Unit normalization ([docs/unit_normalization.md](docs/unit_normalization.md)):** Standardizes all coherence and duration properties to `ns` and errors/probabilities to dimensionless `fraction`. Explicitly inspects declared `unit` first; applies the pre-`2026-05-08` `T1`/`T2` seconds-labeled-`"us"` correction only inside its versioned registry window (`81,072` rows, `821×` empirical separation; **pre-May IBM CSV reference verification remains open**). Ambiguous or out-of-regime values are flagged `ambiguous_unit` (`NaN`), never guessed.
- **Failure-ceiling semantics:** Gate errors `== 1.0` / `>= 0.999` are masked to `null` in Layer 2 (`ceiling_gate`), logged in `adjustments.parquet`, and kept verbatim in Layer 1. When computing gate-calibration failure rates, always use **property-specific denominators** (never divide gate ceilings by all calibration events). A **failed calibration** (saturation/no-result sentinel), a **high measured gate infidelity** (valid degraded gate, kept as research signal), and an **unavailable simulator parameter** (`null` / excluded) are distinct concepts. Readout flip probabilities `== 1.0` (`exact_1_readout_prob`) and `[0.999, 1.0)` (`near_ceiling_ge_999`) are **numerically preserved** because inspection showed they represent real stuck/inverted readout states (`readout_error ≈ 0.5`).
- **Property availability terminology:** Missing upstream properties for a backend (for example, **seven calibration properties are available for `ibm_torino` in the archived upstream dataset**) do **not** imply unsupported hardware capabilities.
- **Separated flags:** `quality_flags` (staleness, ceilings, clock skew, `ro_triple_mixed_ct`, `ambiguous_unit`), `physics_flags` (`t2_gt_2t1`, `t12_out_of_range` — values never overwritten), and `heuristic_flags` (`high_err_1q_gate`, `high_err_2q_gate`, `high_ro_flip_gt_05`, `high_ro_err_gt_25`, `ro_off_8192_grid`, `gate_hierarchy`). Statistical anomalies live separately in `calibration_pipeline/anomaly.py`.
- **Calibration freshness:** Stale values are retained with `age_hours` (`float64`) and `stale` warnings — e.g., `ibm_fez q72 T2` dates from `2025-10-21` (`>10,000 h` old) and is hidden by IBM's web UI. Always inspect `age_hours` before simulator use.
- **Operational status & topology:** `export_csv.py` defaults `"Operational"` to `"Unknown"` (accepts `--operational-csv`). Edges represent **observed historical calibrated CZ pairs**, not authoritative current IBM `backend.target` connectivity.

---

## 5. IBM Validation Scope & Synchronization Strategy

- **IBM reference validation:** Independently reproduced **`3,494 / 3,494` (`100.000%`, `max_ae = 7.869e-14`, `max_re = 5.151e-10`)** against `ibm_fez_calibrations_2026-12-18T08_20_17Z.csv` at `2026-12-18 09:00 UTC` (`extra = 1`: stale `q72 T2`). **Scope limitation:** validates 1 backend × 1 post-May timestamp only; `ibm_kingston`, `ibm_marrakesh`, `ibm_torino`, and pre-May seconds-labeled-`"us"` records lack independent IBM reference CSVs.
- **Causal validation scope:** Exhaustive timestamp-eligibility checks (`calibrated_time`, `first_observed_time`, `available_time <= snapshot_utc`) passed with `0` violations across `78,549,899` non-missing causal cells; independent brute-force latest-eligible-event selection was verified on **`200` representative reference cases** (`0` mismatches).
- **Synchronization strategy ([docs/incremental_sync.md](docs/incremental_sync.md)):** In our measured staging comparison on `ibm_fez`, clean generation-published full rebuilds (`136.8 s`) were faster and used less RAM than the in-memory pandas outer-merge diff (`200.4 s`, `8.1 GB` peak RSS). Full generation rebuilds are therefore retained as the **default strategy** for this repository's current scale; this is **not** a claim that full rebuilds are universally faster than incremental sync. `sync_incremental.py` stays available as an optional revision-aware method.

---

## 6. Installation, CLI Usage & Tests

```bash
# Python >= 3.10 (Linux or Windows; Linux/Rudra execution is NOT TESTED yet)
python3 -m pip install -r requirements.txt
# Optional editable install + pytest:
python3 -m pip install -e ".[dev,analysis]"
```

```bash
# Full v2 archive rebuild (writes into v2_archive/, kept outside Git)
python -X utf8 build_calibration_archive.py \
  --raw-parquet /path/to/train.parquet \
  --out-dir v2_archive \
  --revision dd20e3056deb71a57be16b5ca838aa8f76fb253b \
  --policy retrospective

# Optional revision-aware incremental sync
python -X utf8 sync_incremental.py \
  --raw-parquet /path/to/new_train.parquet \
  --archive-dir v2_archive \
  --revision <new_hf_commit_sha>

# Export single-hour CSV directly from the published root v2 dataset (retrospective or collector-causal)
python -X utf8 export_csv.py --archive-dir . --backend ibm_fez --time "2026-12-18 09:00Z" --policy causal --format long

# Validate snapshot against an IBM web CSV download
python -X utf8 validation/validate_against_ibm.py --archive-dir . --backend ibm_fez --time "2026-12-18 09:00Z" --ibm-csv /path/to/ibm.csv

# Run automated unit & regression tests (stdlib unittest OR pytest)
python -X utf8 -m unittest discover -s tests -v
```

*(**Platform status:** Tested on Windows 11 / Python 3.12.0. **Linux and Rudra Server execution: `NOT TESTED`** — code uses `pathlib`, CLI args, and standard dependencies.)*

---

## 7. Storage Layout & Dual Licensing

- **GitHub (`main`):** Complete validated `v2` pipeline, tests, validation scripts, docs, manifests, **and** the canonical `v2` Parquet archive (`events/`, `ibm_*/`, `adjustments.parquet`, `358.80 MB` total; max single file `84.74 MiB`, ordinary Git — no Git LFS).
- **Ignored locally:** `v2_archive/`, `_staging/`, `generations/`, raw Hugging Face downloads (`train-*.parquet`), `sim_outputs/`, caches, virtualenvs, and credentials.
- **Historical `v1`:** Still recoverable from Git commit `5b00a02`; `v2` is the recommended active research dataset.

**Licensing (separate for code vs data):**
- **Software / scripts / tests / docs:** **MIT License** (see [LICENSE](LICENSE)).
- **Derived calibration data (Parquet / CSV):** **Creative Commons Attribution 4.0 International ([CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/))**, derived from `phanerozoic/qiskit-calibration-drift` (commit `dd20e3056deb71a57be16b5ca838aa8f76fb253b`), originally collected from IBM Quantum `backend.properties()` via Qiskit Runtime by Charles C. Norton. The `SN` (Sunspot Number, CC-BY-NC-4.0) column and all other environmental covariates are **excluded**.
- **Suggested attribution:**
  > Calibration data derived from `phanerozoic/qiskit-calibration-drift` (commit `dd20e3056deb71a57be16b5ca838aa8f76fb253b`, CC-BY-4.0), collected from IBM Quantum `backend.properties()` via Qiskit Runtime (`github.com/CharlesCNorton/qiskit-calibration-drift`). Normalized to `ns` / `fraction` with 31-property event archive, 19-property hourly snapshots, separated quality/physics/heuristic flags, and versioned transformation provenance.

## 8. Additional Documentation
- [DATASET_CARD.md](DATASET_CARD.md) — Draft dataset card for future Hugging Face / research storage release
- [docs/data_schema.md](docs/data_schema.md) — Exact Layer 1, Layer 2, and manifest schemas
- [docs/unit_normalization.md](docs/unit_normalization.md) — Versioned unit-correction registry
- [docs/temporal_semantics.md](docs/temporal_semantics.md) — Retrospective vs collector-causal policies
- [docs/incremental_sync.md](docs/incremental_sync.md) — Revision-aware sync & atomic generations
- [docs/simulator_readiness.md](docs/simulator_readiness.md) — Aer/Stim formulas & eligibility matrix (spec only)
- [docs/migration_plan.md](docs/migration_plan.md) — `v1` → `v2` migration checklist
