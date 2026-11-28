# CriSync-SDN Automated Experimental Audit Report

- Total matched simulation runs: **144**
- Policies evaluated: **12**

## 1. Live End-to-End UDP Data Stream Verification

- **B0_PERIODIC_FIFO**: sent `78` UDP packets (held/yielded `0`), forwarded `78`, received at sink `78`, emergency P99 `475.337 ms`, emergency DMR `0.9667`.
- **CS_CRISYNC_SDN**: sent `78` UDP packets (held/yielded `0`), forwarded `77`, received at sink `77`, emergency P99 `90.494 ms`, emergency DMR `0.0`.

## 2. Policy Aggregate Summary

| policy | runs | emergency_dmr_mean | emergency_dmr_median | emergency_p99_mean_ms | emergency_p99_median_ms | mean_aoi_ms | routine_jain_fairness | total_bytes_mean | infeasibility_rate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ABL_MEAN_DELAY | 12 | 0.0014 | 0.0000 | 41.4473 | 21.1023 | 24.6109 | 0.9998 | 62976.0000 | 0.0000 |
| ABL_NO_PRED | 12 | 0.0014 | 0.0000 | 41.6235 | 21.1023 | 24.4196 | 0.9998 | 62976.0000 | 0.0000 |
| ABL_FIXED_INTERVAL | 12 | 0.0042 | 0.0042 | 33.3384 | 33.5197 | 27.7622 | 0.9998 | 62976.0000 | 0.3846 |
| ABL_NO_SHIELD | 12 | 0.0042 | 0.0042 | 33.3384 | 33.5197 | 27.7622 | 0.9998 | 62976.0000 | 0.0000 |
| ABL_SCALAR_PRIORITY | 12 | 0.0042 | 0.0042 | 33.3384 | 33.5197 | 27.7622 | 0.9998 | 62976.0000 | 0.3846 |
| CS_CRISYNC_SDN | 12 | 0.0042 | 0.0042 | 33.3384 | 33.5197 | 27.7622 | 0.9998 | 62976.0000 | 0.3846 |
| B1_STATIC_QOS | 12 | 0.0042 | 0.0000 | 43.2020 | 21.1023 | 24.9191 | 0.9998 | 62976.0000 | 0.0000 |
| B5_EDF_MAXWEIGHT | 12 | 0.0042 | 0.0000 | 43.2020 | 21.1023 | 24.9191 | 0.9998 | 62976.0000 | 0.0000 |
| B4_PBS_PRED | 12 | 0.0097 | 0.0000 | 61.7150 | 39.3618 | 36.1191 | 0.9998 | 58368.0000 | 0.0000 |
| B2_DELAY_ROUTING | 12 | 0.0097 | 0.0000 | 93.2947 | 83.9498 | 28.4310 | 0.9998 | 62976.0000 | 0.0000 |
| B0_PERIODIC_FIFO | 12 | 0.0368 | 0.0000 | 100.2958 | 85.5588 | 34.6120 | 0.9998 | 62976.0000 | 0.0000 |
| B3_AGE_SYNC | 12 | 0.0528 | 0.0250 | 125.7119 | 118.6060 | 42.7155 | 1.0000 | 58368.0000 | 0.0000 |

## 3. Paired Comparison (CriSync-SDN vs Comparators)

| comparator | n_pairs | dmr_reduction_mean | dmr_ci95_low | dmr_ci95_high | dmr_cliffs_delta | dmr_p_raw | p99_reduction_ms_mean | p99_ci95_low_ms | p99_ci95_high_ms | p99_cliffs_delta | p99_p_raw | dmr_p_holm | p99_p_holm |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| B0_PERIODIC_FIFO | 12 | 0.0326 | 0.0049 | 0.0688 | 0.0833 | 0.2539 | 66.9575 | 42.9526 | 95.8371 | 1.0000 | 0.0005 | 1.0000 | 0.0054 |
| B1_STATIC_QOS | 12 | 0.0000 | -0.0035 | 0.0042 | -0.0833 | 0.5547 | 9.8637 | -8.2999 | 28.8994 | -0.3333 | 0.8501 | 1.0000 | 1.0000 |
| B2_DELAY_ROUTING | 12 | 0.0056 | -0.0021 | 0.0153 | -0.0417 | 0.4609 | 59.9563 | 38.6745 | 84.2590 | 1.0000 | 0.0005 | 1.0000 | 0.0054 |
| B3_AGE_SYNC | 12 | 0.0486 | 0.0153 | 0.0868 | 0.3333 | 0.0547 | 92.3736 | 57.0973 | 128.8421 | 1.0000 | 0.0005 | 0.6016 | 0.0054 |
| B4_PBS_PRED | 12 | 0.0056 | -0.0028 | 0.0153 | 0.0000 | 0.2969 | 28.3767 | 6.8816 | 54.7105 | 0.2778 | 0.1099 | 1.0000 | 0.8789 |
| B5_EDF_MAXWEIGHT | 12 | 0.0000 | -0.0035 | 0.0042 | -0.0833 | 0.5547 | 9.8637 | -8.2999 | 28.8994 | -0.3333 | 0.8501 | 1.0000 | 1.0000 |
| ABL_NO_PRED | 12 | -0.0028 | -0.0049 | -0.0007 | -0.3333 | 0.1250 | 8.2851 | -8.4028 | 25.6929 | -0.3333 | 0.8501 | 1.0000 | 1.0000 |
| ABL_MEAN_DELAY | 12 | -0.0028 | -0.0049 | -0.0007 | -0.3333 | 0.1250 | 8.1089 | -8.6498 | 25.5210 | -0.3333 | 0.8501 | 1.0000 | 1.0000 |
| ABL_SCALAR_PRIORITY | 12 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 1.0000 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 1.0000 | 1.0000 | 1.0000 |
| ABL_FIXED_INTERVAL | 12 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 1.0000 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 1.0000 | 1.0000 | 1.0000 |
| ABL_NO_SHIELD | 12 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 1.0000 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 1.0000 | 1.0000 | 1.0000 |

## 4. Chronological Quantile Predictor Calibration

```json
{
  "gbdt_q95_test": {
    "alpha": 0.95,
    "n_samples": 36,
    "pinball_loss": 1.0878299081512148,
    "empirical_coverage": 1.0,
    "coverage_error": 0.050000000000000044,
    "false_safe_rate": 0.0
  },
  "gbdt_q99_test": {
    "alpha": 0.99,
    "n_samples": 36,
    "pinball_loss": 1.0726705824719935,
    "empirical_coverage": 1.0,
    "coverage_error": 0.010000000000000009,
    "false_safe_rate": 0.0
  },
  "rolling_q99_test": {
    "alpha": 0.99,
    "n_samples": 36,
    "pinball_loss": 2.7795783333333333,
    "empirical_coverage": 0.8333333333333334,
    "coverage_error": 0.15666666666666662,
    "false_safe_rate": 0.16666666666666666
  },
  "kappa": {
    "kappa_95": 10.069609276023158,
    "kappa_99": -9.694483269467884
  }
}
```
