# Incremental Synchronization & Recovery Specification

## Why v1 Append-Only Sync Was Insufficient
v1 appended only hours `> last_snapshot_utc`, could not detect late-arriving or revised historical calibrations, added `stale_cells`/`t2_gt_2t1_cells` onto previous manifest entries instead of recomputing, ignored `sync_state.json`, deduplicated `adjustments.parquet` without `old_value`/`new_value`, and wrote files in place with no lock or rollback.

## v2 Revision-Aware Design (`calibration_pipeline/sync.py`, `io_atomic.py`)
1. **Full event diff against previous generation:** Compares `(backend, property, qubit_a, qubit_b, calibrated_time)` plus `(normalized_value, quality_status, quality_flags, physics_flags, available_time)` to detect **added**, **deleted**, and **modified** events anywhere in history (no blind 72-hour cutoff).
2. **Propagation across month boundaries:** For each changed key, marks every monthly partition from the changed timestamp forward until the next superseding event (plus optional `extra_trailing_days` if trailing anomalies are materialized). If the observed CZ edge key set changes, all scoped months are rebuilt for fixed-schema parity.
3. **Value-aware adjustments dedup:** Includes `old_value` and `new_value` so upstream corrections at the same timestamp are preserved.
4. **Generation-based atomic publication:**
   - Acquires exclusive `.sync.lock`.
   - Builds candidate generation under `_staging/<gen_id>/`.
   - Writes Parquet via sibling temp file → verifies readability & row count → `os.replace()`.
   - Moves complete validated generation into `generations/<gen_id>/` with `generation.json` (`status: "committed"`).
   - Flips `CURRENT.json` in a single atomic `os.replace()`.
   - Retains previous committed generation(s) (`keep_last=2`) for instant rollback.
5. **Conflict policy:** Conflicting duplicate rows (same key & `calibrated_time`, different `raw_value`) raise `ValueError` loudly and leave `CURRENT.json` untouched on the prior valid generation.
