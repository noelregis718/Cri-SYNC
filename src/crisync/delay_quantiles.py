"""Near-future path-delay quantile prediction and chronological calibration.

Implements Section 10.2 of the CriSync-SDN proposal:
  - Rolling empirical P95/P99 baseline & fallback predictor
  - Gradient-boosted quantile regression (alpha = 0.95, 0.99)
  - Chronological train / calibration / test split with conformal safety residual kappa_alpha
  - Pinball loss, empirical coverage, coverage error, and false-safe diagnostics
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Iterable

import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor

from crisync.schemas import PathWindow

FEATURE_COLUMNS = [
    "rtt_q50_ms",
    "rtt_q95_ms",
    "rtt_q99_ms",
    "mad_ms",
    "slope_ms",
    "queue_bytes",
    "util_pct",
    "loss_pct",
    "stale_ms",
    "bandwidth_mbps",
]


def pinball_loss(y_true: np.ndarray, y_pred: np.ndarray, alpha: float) -> float:
    """Compute quantile pinball loss: rho_alpha(v) = v * (alpha - 1[v < 0])."""
    v = np.asarray(y_true, dtype=float) - np.asarray(y_pred, dtype=float)
    return float(np.mean(v * (alpha - (v < 0).astype(float))))


def evaluate_quantile_calibration(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    alpha: float,
) -> dict[str, float]:
    """Return pinball loss, empirical coverage, coverage error, and false-safe rate."""
    yt = np.asarray(y_true, dtype=float)
    yp = np.asarray(y_pred, dtype=float)
    if len(yt) == 0:
        return {
            "alpha": alpha,
            "n_samples": 0,
            "pinball_loss": float("nan"),
            "empirical_coverage": float("nan"),
            "coverage_error": float("nan"),
            "false_safe_rate": float("nan"),
        }
    covered = yt <= yp
    emp_cov = float(np.mean(covered))
    return {
        "alpha": alpha,
        "n_samples": int(len(yt)),
        "pinball_loss": pinball_loss(yt, yp, alpha),
        "empirical_coverage": emp_cov,
        "coverage_error": abs(emp_cov - alpha),
        "false_safe_rate": float(np.mean(~covered)),
    }


def window_to_features(win: PathWindow) -> np.ndarray:
    """Extract fixed feature vector z_{r,t} from a PathWindow."""
    return np.array(
        [
            win.rtt_q50_ms,
            win.rtt_q95_ms,
            win.rtt_q99_ms,
            win.mad_ms,
            win.slope_ms,
            float(win.queue_bytes),
            win.util_pct,
            win.loss_pct,
            win.stale_ms,
            win.bandwidth_mbps,
        ],
        dtype=float,
    )


@dataclass
class DelayQuantileEstimate:
    q50_ms: float
    q95_ms: float
    q99_ms: float
    q99_calibrated_ms: float
    predictor_version: str


class RollingQuantilePredictor:
    """Causal rolling empirical quantile delay estimator (baseline & fallback)."""

    version = "rolling_p99_v1"

    def __init__(self, window_size: int = 30, staleness_penalty_per_s: float = 15.0) -> None:
        self.window_size = window_size
        self.staleness_penalty_per_s = staleness_penalty_per_s
        self._history: dict[str, deque[float]] = {}

    def observe(self, path_id: str, observed_delay_ms: float) -> None:
        buf = self._history.setdefault(path_id, deque(maxlen=self.window_size))
        buf.append(float(observed_delay_ms))

    def predict(self, win: PathWindow, queue_factor_ms: float = 0.0) -> DelayQuantileEstimate:
        buf = self._history.get(win.path_id)
        stale_margin = (win.stale_ms / 1000.0) * self.staleness_penalty_per_s
        if not buf or len(buf) < 3:
            q50 = win.rtt_q50_ms + queue_factor_ms
            q95 = max(win.rtt_q95_ms, q50) + queue_factor_ms
            q99 = max(win.rtt_q99_ms, q95) + queue_factor_ms + stale_margin
            return DelayQuantileEstimate(
                q50_ms=q50,
                q95_ms=q95,
                q99_ms=q99,
                q99_calibrated_ms=q99,
                predictor_version=self.version,
            )

        arr = np.asarray(buf, dtype=float)
        q50 = float(np.percentile(arr, 50)) + queue_factor_ms
        q95 = float(np.percentile(arr, 95)) + queue_factor_ms
        q99 = float(np.percentile(arr, 99)) + queue_factor_ms
        return DelayQuantileEstimate(
            q50_ms=q50,
            q95_ms=q95,
            q99_ms=q99,
            q99_calibrated_ms=q99 + stale_margin,
            predictor_version=self.version,
        )


class GBDTQuantilePredictor:
    """Gradient-boosted quantile regressor with chronological split calibration."""

    version = "gbdt_quantile_conformal_v1"

    def __init__(
        self,
        n_estimators: int = 80,
        max_depth: int = 3,
        learning_rate: float = 0.08,
        random_state: int = 42,
    ) -> None:
        self.model_q95 = GradientBoostingRegressor(
            loss="quantile",
            alpha=0.95,
            n_estimators=n_estimators,
            max_depth=max_depth,
            learning_rate=learning_rate,
            random_state=random_state,
        )
        self.model_q99 = GradientBoostingRegressor(
            loss="quantile",
            alpha=0.99,
            n_estimators=n_estimators,
            max_depth=max_depth,
            learning_rate=learning_rate,
            random_state=random_state,
        )
        self.kappa_95: float = 0.0
        self.kappa_99: float = 0.0
        self.fitted: bool = False
        self.fallback = RollingQuantilePredictor()
        self.calibration_report: dict[str, dict[str, float]] = {}

    def fit_chronological(
        self,
        df: pd.DataFrame,
        target_col: str = "future_delay_ms",
        train_frac: float = 0.60,
        cal_frac: float = 0.20,
    ) -> dict[str, dict[str, float]]:
        """Fit on train block, compute conformal kappa on cal block, evaluate on test block."""
        if len(df) < 30:
            self.fitted = False
            return {}

        n = len(df)
        train_end = max(15, int(n * train_frac))
        cal_end = max(train_end + 8, int(n * (train_frac + cal_frac)))
        if cal_end >= n:
            cal_end = n - 1

        X = df[FEATURE_COLUMNS].to_numpy(dtype=float)
        y = df[target_col].to_numpy(dtype=float)

        X_train, y_train = X[:train_end], y[:train_end]
        X_cal, y_cal = X[train_end:cal_end], y[train_end:cal_end]
        X_test, y_test = X[cal_end:], y[cal_end:]

        self.model_q95.fit(X_train, y_train)
        self.model_q99.fit(X_train, y_train)

        # Conformal residual kappa_alpha on chronological calibration split
        if len(X_cal) > 0:
            cal_pred_95 = self.model_q95.predict(X_cal)
            cal_pred_99 = self.model_q99.predict(X_cal)
            res_95 = y_cal - cal_pred_95
            res_99 = y_cal - cal_pred_99
            self.kappa_95 = float(np.quantile(res_95, 0.95))
            self.kappa_99 = float(np.quantile(res_99, 0.99))
        else:
            self.kappa_95 = 0.0
            self.kappa_99 = 0.0

        self.fitted = True

        report: dict[str, dict[str, float]] = {}
        if len(X_test) > 0:
            pred_test_95 = self.model_q95.predict(X_test) + max(0.0, self.kappa_95)
            pred_test_99 = self.model_q99.predict(X_test) + max(0.0, self.kappa_99)
            report["gbdt_q95_test"] = evaluate_quantile_calibration(y_test, pred_test_95, 0.95)
            report["gbdt_q99_test"] = evaluate_quantile_calibration(y_test, pred_test_99, 0.99)
            # Compare against rolling empirical q99 on the same test window
            rolling_q99 = df["rtt_q99_ms"].iloc[cal_end:].to_numpy(dtype=float)
            report["rolling_q99_test"] = evaluate_quantile_calibration(y_test, rolling_q99, 0.99)
            report["kappa"] = {"kappa_95": self.kappa_95, "kappa_99": self.kappa_99}

        self.calibration_report = report
        return report

    def observe(self, path_id: str, observed_delay_ms: float) -> None:
        self.fallback.observe(path_id, observed_delay_ms)

    def predict(
        self,
        win: PathWindow,
        queue_factor_ms: float = 0.0,
        staleness_penalty_per_s: float = 15.0,
    ) -> DelayQuantileEstimate:
        stale_margin = (win.stale_ms / 1000.0) * staleness_penalty_per_s
        if not self.fitted:
            return self.fallback.predict(win, queue_factor_ms=queue_factor_ms)

        x = window_to_features(win).reshape(1, -1)
        q95_raw = float(self.model_q95.predict(x)[0]) + queue_factor_ms
        q99_raw = max(float(self.model_q99.predict(x)[0]) + queue_factor_ms, q95_raw)
        # Apply calibrated safety residual (never shrink below raw quantile if kappa < 0)
        q99_cal = q99_raw + max(0.0, self.kappa_99) + stale_margin
        return DelayQuantileEstimate(
            q50_ms=win.rtt_q50_ms + queue_factor_ms,
            q95_ms=q95_raw + max(0.0, self.kappa_95),
            q99_ms=q99_raw,
            q99_calibrated_ms=q99_cal,
            predictor_version=self.version,
        )


def build_lagged_delay_dataset(
    path_windows: Iterable[PathWindow],
    observed_next_delays_ms: Iterable[float],
) -> pd.DataFrame:
    """Create chronologically ordered feature/target DataFrame for quantile fitting."""
    rows = []
    for win, next_d in zip(path_windows, observed_next_delays_ms):
        row = win.to_dict()
        row["future_delay_ms"] = float(next_d)
        rows.append(row)
    return pd.DataFrame(rows)
