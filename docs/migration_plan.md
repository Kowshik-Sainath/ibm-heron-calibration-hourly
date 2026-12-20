# Migration Plan (`v1` → `v2`)

## Current Boundary
- **Branch:** `audit/v2-pipeline` (no commit, no push yet)
- **v1 archive:** untouched in place
- **v2 staging:** verified in isolated scratch directory

## Steps After User Approval
1. Run full `v2` rebuild into a new directory (`calibration_data_v2/`) from pinned raw revision (`dd20e305...` or newer HEAD).
2. Run `verify_generation_integrity()` and `validation/validate_against_ibm.py` (`ibm_fez 2026-12-18 09:00Z` -> assert `3,494 / 3,494` match).
3. Run `validation/compare_full_incremental.py` on a 2-revision smoke test (`44955b88...` → `dd20e305...`) confirming `0` unexplained diffs.
4. Generate v1-vs-v2 flag diff report confirming all changed cells trace to `ISS-01` (misaligned flags fixed), `ISS-06` (readout `[0.999,1.0)` & `1.0` preserved), `ISS-15` (heuristics separated), and `ISS-16` (`ro_triple_mixed_ct`).
5. Archive/tag v1 (`v1.0.0-legacy`), promote v2 (consider Git LFS if total archive grows >500 MB), update root `README.md` licensing note (MIT=code, CC-BY-4.0=data), and commit/push on approval.
