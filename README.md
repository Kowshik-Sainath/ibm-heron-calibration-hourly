# `calibration_data` — Fixed-Schema Hourly IBM Heron Calibration Archive

Clean, unit-standardized, hourly (`1h` UTC) Parquet archive built from the Hugging Face dataset [`phanerozoic/qiskit-calibration-drift`](https://huggingface.co/datasets/phanerozoic/qiskit-calibration-drift), with helper scripts to sync new hours incrementally and export human-readable CSV files on demand.

- **Current synced revision (commit SHA):** `dd20e3056deb71a57be16b5ca838aa8f76fb253b`
- **Hugging Face `lastModified`:** `2026-12-20T04:34:49.000Z` (`2026-12-20 10:04:49 IST`)
- **Initial archive build revision:** `44955b8831e2bc1765f0dbfe38c40aabccc198c5` (`2026-12-19T09:06:40.000Z`)
- **Standard units:** **all times and lengths in nanoseconds (`ns`)**; all errors and probabilities as **dimensionless fractions `[0, 1]`**.

---

## 1. Current Sync Watermark (Do Not Lose — Stored in `sync_state.json`)

The next run of `sync_incremental.py` automatically starts from the hour **after** these timestamps:

| Backend | Processor | Qubits / Directed Edges | Last Pushed Snapshot (UTC) | Last Pushed Snapshot (IST) | Raw `last_observed_time` (UTC) |
|---|---|---:|---|---|---|
| `ibm_fez` | Heron r2 | `156` / `352` (`176` edges) | `2026-12-20T03:00:00Z` | `2026-12-20 08:30:00` | `2026-12-20T03:34:08+00:00` |
| `ibm_kingston` | Heron r2 | `156` / `352` (`176` edges) | `2026-12-20T04:00:00Z` | `2026-12-20 09:30:00` | `2026-12-20T04:34:22+00:00` |
| `ibm_marrakesh` | Heron r2 | `156` / `352` (`176` edges) | `2026-12-15T04:00:00Z` | `2026-12-15 09:30:00` | `2026-12-15T04:00:00+00:00` |
| `ibm_torino` | Heron r1 (retired 2026-04-27) | `133` / `300` (`150` edges) | `2026-04-01T14:00:00Z` | `2026-04-01 19:30:00` | `2026-04-01T14:43:42.453400+00:00` |

---

## 2. Folder Layout & What Every File Does

```text
calibration_data/
  ibm_fez/ibm_fez_2026-01.parquet .. 2026-12.parquet         # 12 monthly files, 3,552 keys/hr
  ibm_kingston/ibm_kingston_2026-01.parquet .. 2026-12.parquet
  ibm_marrakesh/ibm_marrakesh_2026-01.parquet .. 2026-12.parquet
  ibm_torino/ibm_torino_2026-01.parquet .. 2026-04.parquet   # 4 monthly files, 3,028 keys/hr
  csv_exports/                                                # On-demand human-readable CSVs
  build_calibration_archive.py                                # Full archive builder (from raw HF Parquet)
  sync_incremental.py                                         # Incremental updater (pushes only new hours)
  export_csv.py                                               # Parquet -> CSV converter (single hour & trends)
  adjustments.parquet                                         # Audit log of every unit rescale & masked ceiling
  validation_manifest.csv                                     # Row counts, flags, sizes, SHA-256 per file
  sync_state.json                                             # Saved last-pushed watermark per backend
  README.md                                                   # This file
```

### Python Scripts Explained

| File | Purpose | When to run it |
|---|---|---|
| **`export_csv.py`** | Converts any hourly snapshot (or multi-day time range trend) from Parquet into a human-readable CSV inside `csv_exports/`. Supports wide IBM-style CSV (`ns` or `us`), full long CSV with flags, and trend CSVs filtered by property/qubit/edge. | Anytime you want to open a snapshot or plot trends in Excel. |
| **`sync_incremental.py`** | Reads `sync_state.json`, checks each backend's latest stored hour, appends **only** new hours from a newly downloaded raw Hugging Face Parquet, appends only new adjustment rows to `adjustments.parquet`, updates `validation_manifest.csv`, and saves the new watermark. | Whenever you download a newer Hugging Face version. |
| **`build_calibration_archive.py`** | Builds the entire 40-file `calibration_data` archive from scratch from the raw Hugging Face Parquet, running all cleaning, unit conversions (`s/us -> ns`), quality/physics/identity/time/outlier checks, ceiling masking, and SHA-256 manifest generation. | Only for a full clean rebuild (e.g., if you change schema rules). |

### Data & Audit Files Explained
- **`adjustments.parquet`** — row-level audit trail (`backend`, `property`, `qubit_a`, `qubit_b`, `calibrated_time`, `field`, `old_value`, `new_value`, `reason`). Logs every `T1`/`T2` `s -> ns` fix, `us -> ns` conversion, and masked failure ceiling (`>= 0.999 -> null`).
- **`validation_manifest.csv`** — one row per monthly Parquet file with hour count, row count, `ok`/`flagged`/`ceiling`/`missing` totals, check counters (`t2_gt_2t1_cells`, `stale_cells`, `dup_dropped`, `dir_pair_sym_violations`, `ro_triple_mismatch_events`, `ro_off_8192_events`, `neg_obs_age_events`, `outlier_mad_z5_events`), byte size, and SHA-256 hash.
- **`sync_state.json`** — exact per-backend watermark (`last_snapshot_utc`, `last_snapshot_ist`, `last_observed_time_utc`, `last_calibrated_time_utc`) so incremental syncs never overlap or skip hours.

---

## 3. How to Export Readable CSV Files (`export_csv.py`)

Run these from `C:\Users\reddy\Desktop\Quantum\calibration_data` (CSVs are saved into `csv_exports\`):

```powershell
# 1. Single hour snapshot — IBM-style 21-column CSV (default: T1/T2 in ns)
python -X utf8 export_csv.py --backend ibm_fez --time "2026-12-18 11:00Z"

# 2. Same using India time (IST) and T1/T2 in microseconds (matches IBM web CSV)
python -X utf8 export_csv.py --backend ibm_fez --time "2026-12-18 17:00+05:30" --t12-unit us

# 3. Single hour snapshot — full long CSV (shows status, flags, calibrated_time, age_hours)
python -X utf8 export_csv.py --backend ibm_fez --time "2026-12-18 11:00Z" --format long

# 4. Trend CSV for one property & qubit across dates (ready for Excel line charts)
python -X utf8 export_csv.py --backend ibm_fez --start "2026-12-10" --end "2026-12-20 03:00Z" --property T1 --qubit 0

# 5. Trend CSV for a two-qubit CZ edge across dates
python -X utf8 export_csv.py --backend ibm_fez --start "2026-12-10" --end "2026-12-20 03:00Z" --property cz_gate_error --qubit 104 --qubit-b 105
```

### How to Sync Newer Hugging Face Data Later

```powershell
# After downloading a newer train-00000-of-00001.parquet from Hugging Face:
python -X utf8 sync_incremental.py `
  --raw-parquet path\to\new_train.parquet `
  --revision <hf_commit_sha> `
  --last-modified <hf_lastModified_iso>
```

### Quick Python Read (No CSV Needed)

```python
import pandas as pd

df = pd.read_parquet(
    r"C:\Users\reddy\Desktop\Quantum\calibration_data\ibm_fez\ibm_fez_2026-12.parquet",
    filters=[("snapshot_utc", "==", pd.Timestamp("2026-12-18 11:00:00+00:00"))],
)
usable = df[df["status"].isin(["ok", "flagged"])]  # excludes missing & ceiling
```

---

## 4. Fixed Parquet Schema & Standard Units

All **40** monthly Parquet files share the **exact same 13-column schema**:

| Column | Arrow Type | Description |
|---|---|---|
| `snapshot_utc` | `timestamp[ms, tz=UTC]` | Hourly grid timestamp (UTC) |
| `backend` | `string` | `ibm_fez`, `ibm_kingston`, `ibm_marrakesh`, `ibm_torino` |
| `property` | `string` | Canonical IBM property name (19 fixed properties below) |
| `scope` | `string` | `qubit`, `gate1q`, or `gate2q` |
| `qubit_a` | `int16` | Qubit index (`0..155` Heron r2; `0..132` `ibm_torino`) |
| `qubit_b` | `int16` | Coupled neighbor for `gate2q`; `-1` for single-qubit properties |
| `value` | `float64` | Value in `ns` or `fraction`; **`null` when `status` is `missing` or `ceiling`** |
| `unit` | `string` | `"ns"` (all times/lengths) or `"fraction"` (all errors/probs) |
| `status` | `string` | `"ok"`, `"flagged"`, `"ceiling"`, or `"missing"` |
| `flags` | `string` | Pipe-delimited review flags (`""` when none) |
| `calibrated_time` | `timestamp[us, tz=UTC]` | Latest IBM `calibrated_time <= snapshot_utc`; `null` if missing |
| `age_hours` | `float32` | `snapshot_utc - calibrated_time` in hours |
| `regime` | `string` | `"pre_2026-05-08"` or `"post_2026-05-08"` |

### The 19 Fixed Properties Included
- **Coherence (`ns`):** `T1`, `T2`
- **Readout (`fraction`):** `readout_error`, `prob_meas0_prep1`, `prob_meas1_prep0`, `init_error`, `measure_gate_error`, `measure_2_gate_error`
- **Readout length (`ns`):** `readout_length`
- **1Q gate errors (`fraction`):** `id_gate_error`, `rx_gate_error`, `rz_gate_error` (virtual Z, always `0.0`), `sx_gate_error`, `x_gate_error`, `xslow_gate_error`
- **1Q gate length (`ns`):** `sx_gate_length`
- **2Q gate errors (`fraction`):** `cz_gate_error`, `rzz_gate_error`
- **2Q gate length (`ns`):** `cz_gate_length`

*(Excluded from this archive: 4 raw discriminator thresholds `measure_*_threshold` with arbitrary units `-1.48e9..+7.86e8`, 4 reset/measure-reset lengths, and 8 extra/duplicate gate lengths including virtual `rz_gate_length`.)*

### `status` & `flags` Reference
- **`status="missing"`:** no calibration with `calibrated_time <= snapshot_utc` exists (`value = null`). E.g., `ibm_torino` lacks 12 of the 19 properties; `ibm_kingston` lacks `T1`/`T2` on `q146`; `init_error` appears on Heron r2 starting Aug 2026 (`120–147/156` qubits).
- **`status="ceiling"`:** error/probability `>= 0.999` (IBM's "no result" ceiling); `value = null` here, original value logged in `adjustments.parquet`.
- **`status="flagged"`:** valid value present, accompanied by one or more review flags in `flags`:
  - `stale` (exceeds cadence threshold: `T1`/`T2`/`xslow` `96h`, readout/`init` `24h`, `cz`/`sx`/`rzz` `48h`, `id`/`x`/`rx`/`measure_2` `72h`)
  - `t2_gt_2t1`, `t12_out_of_range` (`<1,000 ns` or `>1,000,000 ns`), `high_err_1q` (`>0.05`), `high_err_2q` (`>0.20`), `p_flip_gt_05` (`>0.5`), `prob_zero` (non-`rz` error/prob `== 0.0`)
  - `len_band` (outside `[10, 5000] ns`), `len_changed` (differs from modal length on that key), `gate_hierarchy` (`cz < max(endpoint sx)`)
  - `ro_off_8192_grid` (note: `933` `ibm_fez` and `3` `ibm_marrakesh` rows match a valid `1/10000` shot grid), `ro_triple_mismatch`
  - `neg_obs_age` (`calibrated_time > observed_time` clock skew), `outage_nov2026` (`2026-11-13..18`), `outlier_mad_z` (`|robust log z| > 5`)
  - `sec_to_ns_fixed` (informational only — does **not** set `status="flagged"`)

---

## 5. Upstream Dataset Details, Sources & License

### Source Dataset
- **Name:** `phanerozoic/qiskit-calibration-drift` on Hugging Face
- **URL:** https://huggingface.co/datasets/phanerozoic/qiskit-calibration-drift
- **Collector source:** https://github.com/CharlesCNorton/qiskit-calibration-drift
- **How it is collected:** A GitHub Action polls IBM Quantum `backend.properties()` on available Heron devices (all at IBM Yorktown Heights, NY, `lat=41.27, lon=-73.78`) every 30 minutes, reads IBM's historical properties since the previous poll, and appends events keyed on `(backend, property, qubit_a, qubit_b, calibrated_time)` starting `2026-01-31`.
- **Upstream data sources:**
  - Calibration parameters: **IBM Quantum `backend.properties()` via Qiskit Runtime**.
  - Environmental & space-weather covariates *(not copied into `calibration_data`)*: GFZ Helmholtz Centre for Geosciences (Matzka et al. 2021, *Space Weather*, doi:10.1029/2020SW002641), WDC-SILSO (`SN`), NOAA SWPC (Kp fallback, Bz, Dst, 10 cm flux), NMDB Newark neutron monitor, `api.weather.gov` (KHPN), plus archive fills from Iowa Environmental Mesonet (KHPN), NASA CDAWeb (Wind MFI / ACE MFI), NASA SPDF OMNI2 (King & Papitashvili 2005, doi:10.1029/2004JA010649), and DRAO Penticton 10.7 cm flux.

### License & Attribution Requirements
- **Upstream license:** **CC-BY-4.0** (Creative Commons Attribution 4.0 International), **except** the Sunspot Number column (`SN`), which is **CC-BY-NC-4.0** (Non-Commercial) per WDC-SILSO licensing.
- **This `calibration_data` archive:** Contains **only** the 19 IBM calibration properties (none of the 16 weather/space-weather columns, and **specifically excludes `SN`**). Under CC-BY-4.0, you may use, share, and adapt it for research or commercial work **provided you give appropriate attribution**, link to the license ([CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/)), and indicate changes made.
- **Suggested attribution when publishing or sharing derived results:**
  > Calibration data derived from `phanerozoic/qiskit-calibration-drift` (commit `dd20e3056deb71a57be16b5ca838aa8f76fb253b`, CC-BY-4.0), originally collected from IBM Quantum `backend.properties()` via Qiskit Runtime by Charles C. Norton (`github.com/CharlesCNorton/qiskit-calibration-drift`). Modified to fixed hourly UTC snapshots with all times normalized to nanoseconds, failure ceilings (`>= 0.999`) masked to null, and quality/physics review flags added.

*(If you ever use the raw Hugging Face Parquet directly and include the `SN` column, the **non-commercial CC-BY-NC-4.0** restriction applies to `SN`.)*

---

## 6. Known Data Caveats to Keep in Mind
- **Pre- vs post-`2026-05-08` regime shift:** `cz_gate_error` and `sx_gate_error` recalibrated ~hourly (`95.6%` unchanged values) before `2026-05-08` and ~daily afterward. Do **not** mix pre- and post-May data blindly for forecasting (`regime` column labels every row).
- **Historical `T1`/`T2` unit bug (fixed here):** rows before `2026-05-08` (and 100% of `ibm_torino`) were stored in seconds labeled `"us"`. `build_calibration_archive.py` and `sync_incremental.py` rescale by **value** (`< 0.01 -> *1e9` ns; else `*1e3` ns) and record every row in `adjustments.parquet`.
- **Ignore `is_new_measurement`:** in the raw dataset, `67.9%–88.6%` of fresh `calibrated_time` events with unchanged values are flagged `False`. All snapshots here use every deduplicated event.
- **Stale qubits:** `ibm_fez` `q72` `T2` dates from `2025-10-21` (`~423 days` old) and violates `T2 <= 2*T1`. Always inspect `status` and `flags` before feeding values to Stim/Qiskit Aer.
- **Validation vs IBM live download:** Verified `3,494 / 3,494` (`100.000%`) match within `rtol=1e-9` against IBM's `ibm_fez_calibrations_2026-12-18T08_20_17Z.csv` (`T1`/`T2` compared in `ns`).
