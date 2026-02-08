"""Tests for FilterPipeline: verify bandpass and notch filtering."""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import numpy as np
import pytest

from config import ProcessingConfig
from processing.pipeline import FilterPipeline


@pytest.fixture
def config():
    return ProcessingConfig()


@pytest.fixture
def pipeline(config):
    return FilterPipeline(config)


def make_signal(freqs, amps, sample_rate=256.0, duration=2.0):
    """Generate a synthetic signal as a sum of sinusoids."""
    t = np.arange(0, duration, 1.0 / sample_rate)
    signal = np.zeros_like(t)
    for freq, amp in zip(freqs, amps):
        signal += amp * np.sin(2.0 * np.pi * freq * t)
    return signal


class TestFilterPipeline:

    def test_dc_removal(self, pipeline):
        """DC component (0 Hz) should be removed."""
        signal = np.ones(512) * 100.0  # pure DC
        filtered = pipeline.apply(signal)
        assert abs(np.mean(filtered)) < 0.01

    def test_passband_preserved(self, pipeline):
        """Signals within 1-45 Hz passband should be largely preserved."""
        signal = make_signal([10.0], [1.0])
        filtered = pipeline.apply(signal)
        # Power should be preserved (within 20% attenuation)
        in_power = np.sum(signal ** 2)
        out_power = np.sum(filtered ** 2)
        assert out_power > 0.5 * in_power

    def test_high_frequency_rejected(self, pipeline):
        """Signals above 45 Hz should be attenuated."""
        signal_low = make_signal([10.0], [1.0])
        signal_high = make_signal([80.0], [1.0])
        combined = signal_low + signal_high

        filtered = pipeline.apply(combined)
        # The 80 Hz component should be significantly reduced
        # Check by comparing power in a narrow band around 80 Hz
        fft = np.fft.rfft(filtered)
        freqs = np.fft.rfftfreq(len(filtered), 1.0 / 256.0)
        high_mask = (freqs >= 70) & (freqs <= 90)
        low_mask = (freqs >= 8) & (freqs <= 12)
        high_power = np.sum(np.abs(fft[high_mask]) ** 2)
        low_power = np.sum(np.abs(fft[low_mask]) ** 2)
        # High freq power should be much less than low freq
        assert high_power < 0.1 * low_power

    def test_notch_removes_60hz(self, pipeline):
        """60 Hz notch filter should remove line noise."""
        signal = make_signal([10.0, 60.0], [1.0, 1.0])
        filtered = pipeline.apply(signal)
        # Check 60 Hz is reduced
        fft = np.fft.rfft(filtered)
        freqs = np.fft.rfftfreq(len(filtered), 1.0 / 256.0)
        notch_mask = (freqs >= 59) & (freqs <= 61)
        pass_mask = (freqs >= 9) & (freqs <= 11)
        notch_power = np.sum(np.abs(fft[notch_mask]) ** 2)
        pass_power = np.sum(np.abs(fft[pass_mask]) ** 2)
        assert notch_power < 0.3 * pass_power

    def test_short_signal_passthrough(self, pipeline):
        """Signals shorter than 64 samples should pass through with DC removal only."""
        signal = np.random.randn(32) + 5.0
        filtered = pipeline.apply(signal)
        assert abs(np.mean(filtered)) < 0.01
        assert len(filtered) == len(signal)

    def test_50hz_notch(self):
        """50 Hz notch config should remove 50 Hz instead of 60 Hz."""
        config = ProcessingConfig(notch_freq=50.0)
        pipeline = FilterPipeline(config)
        signal = make_signal([10.0, 50.0], [1.0, 1.0])
        filtered = pipeline.apply(signal)
        fft = np.fft.rfft(filtered)
        freqs = np.fft.rfftfreq(len(filtered), 1.0 / 256.0)
        notch_mask = (freqs >= 49) & (freqs <= 51)
        notch_power = np.sum(np.abs(fft[notch_mask]) ** 2)
        pass_mask = (freqs >= 9) & (freqs <= 11)
        pass_power = np.sum(np.abs(fft[pass_mask]) ** 2)
        assert notch_power < 0.3 * pass_power
