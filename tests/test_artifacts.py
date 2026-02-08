"""Tests for ArtifactDetector: verify rejection of bad channels."""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pytest

from config import ProcessingConfig
from processing.artifacts import ArtifactDetector


@pytest.fixture
def config():
    return ProcessingConfig()


@pytest.fixture
def detector(config):
    return ArtifactDetector(config)


class TestArtifactDetector:

    def test_clean_channels_not_rejected(self, detector):
        """Channels with normal std should not be rejected."""
        stds = [10.0, 12.0, 11.0, 9.0]
        exceed = [0.0, 0.0, 0.0, 0.0]
        p99 = [50.0, 60.0, 55.0, 45.0]
        artifacts = detector.detect_artifacts(stds, exceed, p99, 4)
        assert artifacts == []

    def test_flatline_rejected(self, detector):
        """Channel with near-zero std (flatline) should be rejected."""
        stds = [10.0, 0.001, 11.0, 9.0]  # ch 1 is flatline
        exceed = [0.0, 0.0, 0.0, 0.0]
        p99 = [50.0, 0.5, 55.0, 45.0]
        artifacts = detector.detect_artifacts(stds, exceed, p99, 4)
        assert 1 in artifacts

    def test_high_amplitude_rejected(self, detector):
        """Channel with high exceed ratio should be rejected."""
        stds = [10.0, 12.0, 11.0, 9.0]
        exceed = [0.0, 0.0, 0.8, 0.0]  # ch 2 exceeds amplitude threshold
        p99 = [50.0, 60.0, 55.0, 45.0]
        artifacts = detector.detect_artifacts(stds, exceed, p99, 4)
        assert 2 in artifacts

    def test_spike_rejected(self, detector):
        """Channel with high p99 (spike) should be rejected."""
        stds = [10.0, 12.0, 11.0, 9.0]
        exceed = [0.0, 0.0, 0.0, 0.0]
        p99 = [50.0, 60.0, 55.0, 1600.0]  # ch 3 has spike
        artifacts = detector.detect_artifacts(stds, exceed, p99, 4)
        assert 3 in artifacts

    def test_keep_best_when_all_rejected(self, detector):
        """When all channels are bad, keep the best half."""
        stds = [0.001, 0.001, 0.002, 0.001]  # all flatline
        exceed = [0.1, 0.1, 0.05, 0.1]
        p99 = [100.0, 100.0, 80.0, 100.0]
        artifacts = detector.detect_artifacts(stds, exceed, p99, 4)
        # Should keep at least 2 channels (n_channels // 2)
        assert len(artifacts) <= 2

    def test_signal_quality_clean_channels(self, detector):
        """Clean channels should yield high quality score."""
        stds = [10.0, 12.0, 11.0, 9.0]
        quality = detector.compute_signal_quality(stds, [])
        assert quality > 0.8

    def test_signal_quality_with_artifacts(self, detector):
        """Artifact channels should lower quality score."""
        stds = [10.0, 12.0, 11.0, 9.0]
        quality_clean = detector.compute_signal_quality(stds, [])
        quality_dirty = detector.compute_signal_quality(stds, [0, 1])
        assert quality_dirty < quality_clean

    def test_signal_quality_empty(self, detector):
        """Empty input should return 0."""
        assert detector.compute_signal_quality([], []) == 0.0

    def test_nan_std_rejected(self, detector):
        """Channel with NaN std should be rejected."""
        stds = [10.0, float('nan'), 11.0, 9.0]
        exceed = [0.0, 0.0, 0.0, 0.0]
        p99 = [50.0, 50.0, 55.0, 45.0]
        artifacts = detector.detect_artifacts(stds, exceed, p99, 4)
        assert 1 in artifacts
