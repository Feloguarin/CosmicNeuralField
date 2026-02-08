"""CalibrationFSM: baseline estimation with median/MAD statistics."""

from __future__ import annotations

import enum
import logging
import time
from dataclasses import dataclass, field
from typing import List

import numpy as np

from config import CalibrationConfig

logger = logging.getLogger(__name__)


class CalibrationState(enum.Enum):
    BUFFERING = "buffering"
    CALIBRATING = "calibrating"
    COMPLETE = "complete"
    FALLBACK = "fallback"


@dataclass
class CalibrationBaseline:
    """Baseline statistics from calibration."""
    focus_mean: float = 0.0
    focus_std: float = 1.0
    calm_mean: float = 0.0
    calm_std: float = 1.0
    alpha_baseline: float = 0.01
    use_zscore: bool = True


class CalibrationFSM:
    """Finite state machine for EEG baseline calibration.

    States: BUFFERING -> CALIBRATING -> COMPLETE/FALLBACK
    Collects good-quality metric samples during the calibration window,
    then estimates baseline via median/MAD.
    """

    def __init__(self, config: CalibrationConfig) -> None:
        self._config = config
        self._state = CalibrationState.BUFFERING
        self._samples: List[dict] = []
        self._start_time: float | None = None
        self._current_duration = config.duration
        self.baseline = CalibrationBaseline()

    @property
    def state(self) -> CalibrationState:
        return self._state

    @property
    def is_calibrating(self) -> bool:
        return self._state in (CalibrationState.BUFFERING, CalibrationState.CALIBRATING)

    @property
    def is_complete(self) -> bool:
        return self._state in (CalibrationState.COMPLETE, CalibrationState.FALLBACK)

    @property
    def start_time(self) -> float | None:
        return self._start_time

    @property
    def good_sample_count(self) -> int:
        return len(self._samples)

    def ensure_started(self) -> None:
        """Ensure the calibration timer has started."""
        if self._start_time is None:
            self._start_time = time.time()
            self._state = CalibrationState.CALIBRATING

    def progress(self) -> float:
        """Return calibration progress as 0.0-1.0."""
        if self.is_complete:
            return 1.0
        if self._start_time is None:
            return 0.0
        elapsed = time.time() - self._start_time
        return min(elapsed / self._current_duration, 1.0)

    def update(
        self,
        focus_log: float,
        calm_composite: float,
        frontal_alpha_avg: float,
        signal_quality: float,
        n_clean: int,
    ) -> float:
        """Update calibration state machine. Returns progress (0.0-1.0)."""
        if self.is_complete:
            return 1.0

        self.ensure_started()
        now = time.time()
        elapsed = now - self._start_time
        progress = min(elapsed / self._current_duration, 1.0)

        cfg = self._config
        sample_is_good = (
            np.isfinite(focus_log)
            and np.isfinite(calm_composite)
            and signal_quality >= cfg.min_quality
            and n_clean >= 2
        )
        if sample_is_good:
            self._samples.append({
                "focus_log": focus_log,
                "calm_composite": calm_composite,
                "frontal_alpha_avg": frontal_alpha_avg,
            })

        if elapsed >= self._current_duration:
            n_samples = len(self._samples)

            # Extend calibration if not enough good samples yet
            if n_samples < cfg.min_good_samples and elapsed < cfg.max_duration:
                self._current_duration = min(
                    self._current_duration + cfg.extension_step,
                    cfg.max_duration,
                )
                return min(elapsed / self._current_duration, 1.0)

            # Compute baselines
            self._finalize(n_samples)
            progress = 1.0

        return progress

    def _finalize(self, n_samples: int) -> None:
        """Compute baseline statistics and transition to final state."""
        cfg = self._config
        bl = self.baseline

        focus_vals = [s["focus_log"] for s in self._samples]
        calm_vals = [s["calm_composite"] for s in self._samples]
        alpha_vals = [
            s["frontal_alpha_avg"] for s in self._samples
            if s["frontal_alpha_avg"] > 0
        ]

        if focus_vals:
            f_arr = np.asarray(focus_vals, dtype=np.float64)
            f_med = float(np.median(f_arr))
            f_mad = float(np.median(np.abs(f_arr - f_med)))
            bl.focus_mean = f_med
            bl.focus_std = max(cfg.mad_scale * f_mad, cfg.min_std)

        if calm_vals:
            c_arr = np.asarray(calm_vals, dtype=np.float64)
            c_med = float(np.median(c_arr))
            c_mad = float(np.median(np.abs(c_arr - c_med)))
            bl.calm_mean = c_med
            bl.calm_std = max(cfg.mad_scale * c_mad, cfg.min_std)

        if alpha_vals:
            bl.alpha_baseline = float(
                np.median(np.asarray(alpha_vals, dtype=np.float64))
            )

        if n_samples < cfg.min_zscore_samples:
            bl.use_zscore = False
            self._state = CalibrationState.FALLBACK
        else:
            self._state = CalibrationState.COMPLETE

        logger.info(
            "Calibration %s (good_n=%d, zscore=%s): "
            "focus_mean=%.3f, focus_std=%.3f, calm_mean=%.3f, calm_std=%.3f",
            self._state.value, n_samples, bl.use_zscore,
            bl.focus_mean, bl.focus_std,
            bl.calm_mean, bl.calm_std,
        )
