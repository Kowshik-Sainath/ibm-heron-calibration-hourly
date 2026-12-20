# Simulator Readiness Specification (Aer & Stim)

> Specification only — production noise-model builders belong to the next project phase after archive migration is approved.

## 1. Mathematical Parameter Conversions

### Average Gate Infidelity `r` (measured) vs Channel Parameters
- **Qiskit Aer depolarizing channel** ($\mathcal{E}(\rho) = (1-\lambda)\rho + \lambda I/d$):
  $$\lambda = \frac{d}{d-1}\, r \quad\text{($d=2$: $\lambda=2r$; $d=4$: $\lambda=\tfrac{4}{3}r$)}$$
- **Stim depolarizing Pauli channel** (`DEPOLARIZE1(p)` / `DEPOLARIZE2(p)`, total non-identity Pauli probability $p$):
  $$p = \frac{d+1}{d}\, r \quad\text{($d=2$: $p=\tfrac{3}{2}r$; $d=4$: $p=\tfrac{5}{4}r$)}$$
- **Pauli-twirled thermal relaxation** ($a = e^{-t_g/T_1}$, $b = e^{-t_g/T_2}$):
  $$p_X = p_Y = \frac{1-a}{4}, \qquad p_Z = \frac{1 + a - 2b}{4}$$
  Positivity requires $T_2 \le 2T_1$ (`p_Z >= 0`). On `ibm_fez q72` (`T1=19.07 us`, `T2=99.16 us`, `t_g=68 ns`), unclipped `p_Z = -5.471e-4` (invalid!).

### Thermal-Relaxation + Depolarizing Consistency
Measured `r` already contains thermal relaxation during `t_g`. When composing both channels, compute residual depolarizing error from the ratio of measured vs thermal-only average gate fidelity. **If measured `r` is lower than thermal relaxation alone predicts, do NOT silently clamp residual noise to zero and pretend consistency holds** — emit a `model_calibration_inconsistency` flag and record the exact deficit.

## 2. Simulator Data-Eligibility Matrix

| Status / Flag | Physical Profiling | Qiskit Aer | Stim | Policy |
|---|---|---|---|---|
| `ok` | Include | Direct | Direct | Trace to `calibrated_time` |
| `stale` | Include (report age) | Conditional | Conditional | Require explicit `--max-age-h` |
| `t2_gt_2t1` | Include (keep raw!) | Clip `t2_eff=min(t2,2*t1)` or exclude | **Clip required** (`p_Z<0`) | Log every clamp with provenance |
| `ceiling_gate` (`exact_1_gate_ceiling` / `gate_ge_999_ceiling`) | Count separately | **Exclude** | **Exclude** | Never use `1.0` as real gate rate |
| `exact_1_readout_prob` / `near_ceiling_ge_999` | Include (stuck/inverted RO!) | Conditional | Conditional | Explicit review; do not mask silently |
| `missing` | Report % | **Exclude** | **Exclude** | Never silently impute |
| `ambiguous_unit` / `invalid` | Quarantine | **Exclude** | **Exclude** | Manual review required |
| `ro_triple_mixed_ct` | Prefer Layer 1 | Prefer equal-`ct` Layer 1 | Prefer equal-`ct` Layer 1 | Conditional probabilities `P(0\|1)`, `P(1\|0)` |
| `high_err_1q_gate` / `high_err_2q_gate` / outliers | Include (**real signal!**) | Include | Include | Preserve TLS & degradation |
| `ro_off_8192_grid` / `gate_hierarchy` / `neg_obs_age` | Info | Direct | Direct | Diagnostic heuristics only |

## 3. Effects NOT Available From This Dataset
- `reset_error` (`init_error` is missing `60%–68%` pre-Aug-2026; do not silently substitute!)
- Qubit frequency, anharmonicity, operational status, authoritative current `backend.target`
- Crosstalk / ZZ coupling, leakage to `|2>`, coherent rotation errors, correlated bursts, non-Markovian 1/f noise, syndrome data.
All resulting noise models must be labeled **calibration-derived Pauli/thermal approximations**, never exact IBM hardware replicas.
