"""Tests for CalibrationFSM: verify state transitions and baseline estimation."""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import time
import pytest
import numpy as np

from config import CalibrationConfig
from processing.calibration import CalibrationFSM, CalibrationState


@pytest.fixture
def config():
    return CalibrationConfig(
        duration=0.5,  # short for testing
        max_duration=1.5,
        min_good_samples=5,
        min_zscore_samples=3,
    )


@pytest.fixture
def fsm(config):
    return CalibrationFSM(config)


class TestCalibrationFSM:

    def test_initial_state(self, fsm):
        """FSM should start in BUFFERING state."""
        assert fsm.state == CalibrationState.BUFFERING
        assert fsm.is_calibrating is True
        assert fsm.is_complete is False

    def test_ensure_started(self, fsm):
        """ensure_started should transition to CALIBRATING."""
        fsm.ensure_started()
        assert fsm.state == CalibrationState.CALIBRATING
        assert fsm.start_time is not None

    def test_progress_before_start(self, fsm):
        """Progress should be 0 before calibration starts."""
        assert fsm.progress() == 0.0

    def test_progress_during_calibration(self, fsm):
        """Progress should increase during calibration."""
        fsm.ensure_started()
        time.sleep(0.1)
        progress = fsm.progress()
        assert 0.0 < progress < 1.0

    def test_completion_with_good_samples(self, fsm):
        """FSM should complete after duration with enough good samples."""
        fsm.ensure_started()

        # Pre-load samples while still within the calibration window
        fsm._start_time = time.time()
        for i in range(10):
            fsm._samples.append({
                "focus_log": -0.5 + i * 0.05,
                "calm_composite": -1.0 + i * 0.1,
                "frontal_alpha_avg": 5.0 + i * 0.2,
            })

        # Now back-date start so elapsed > duration
        fsm._start_time = time.time() - 2.0

        # One more update to trigger finalization
        fsm.update(-0.3, -0.8, 5.0, 0.8, 4)

        assert fsm.is_complete is True
        assert fsm.state == CalibrationState.COMPLETE

    def test_baseline_estimation(self, fsm):
        """Baseline should be estimated from median/MAD of good samples."""
        fsm.ensure_started()

        focus_vals = [-0.5, -0.4, -0.3, -0.35, -0.45]
        calm_vals = [-1.0, -0.9, -0.8, -0.85, -0.95]

        # Pre-load samples
        for f, c in zip(focus_vals, calm_vals):
            fsm._samples.append({
                "focus_log": f,
                "calm_composite": c,
                "frontal_alpha_avg": 5.0,
            })

        # Back-date start so elapsed > duration
        fsm._start_time = time.time() - 2.0

        # Trigger finalization
        fsm.update(-0.3, -0.8, 5.0, 0.8, 4)

        bl = fsm.baseline
        # Median of all focus_vals including the update call sample
        all_focus = focus_vals + [-0.3]
        assert abs(bl.focus_mean - np.median(all_focus)) < 0.01
        assert bl.focus_std > 0

    def test_fallback_with_few_samples(self):
        """Should fall back (no zscore) with too few good samples."""
        config = CalibrationConfig(
            duration=0.1,
            max_duration=0.2,
            min_good_samples=2,
            min_zscore_samples=100,  # impossibly high
        )
        fsm = CalibrationFSM(config)
        fsm.ensure_started()
        fsm._start_time = time.time() - 0.5

        for _ in range(5):
            fsm.update(-0.5, -1.0, 5.0, 0.8, 4)

        assert fsm.state == CalibrationState.FALLBACK
        assert fsm.baseline.use_zscore is False

    def test_extension_when_insufficient_samples(self):
        """Duration should be extended if not enough good samples yet."""
        config = CalibrationConfig(
            duration=0.1,
            max_duration=2.0,
            min_good_samples=100,  # more than we'll provide
            extension_step=0.5,
        )
        fsm = CalibrationFSM(config)
        fsm.ensure_started()
        fsm._start_time = time.time() - 0.2  # past initial duration

        # Only provide a few samples — not enough
        fsm.update(-0.5, -1.0, 5.0, 0.8, 4)

        # Should still be calibrating (extended)
        assert fsm.is_calibrating is True
