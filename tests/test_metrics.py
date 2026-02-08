"""Tests for MetricsEngine: verify focus/calm respond to synthetic signals."""

import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import numpy as np
import pytest

from config import ProcessingConfig, CalibrationConfig, ChannelMap
from hardware.base import EEGChunk
from processing.metrics import MetricsEngine


def make_engine():
    return MetricsEngine(ProcessingConfig(), CalibrationConfig(), ChannelMap())


def generate_band_dominant_chunk(dominant_freq, n_batches=200, sample_rate=256.0):
    """Generate EEG chunks where one frequency band dominates."""
    chunks = []
    t = 0.0
    dt = 1.0 / sample_rate
    for _ in range(n_batches):
        samples = np.zeros((4, 4), dtype=np.float64)
        for i in range(4):
            tt = t + i * dt
            for ch in range(4):
                # Dominant frequency at high amplitude
                samples[i, ch] = (
                    10.0 * np.sin(2.0 * np.pi * dominant_freq * tt + ch * 0.3)
                    + np.random.randn() * 0.5
                )
        t += 4 * dt
        chunks.append(EEGChunk(samples=samples, sample_rate=sample_rate))
    return chunks


class TestMetricsEngine:

    def test_pre_roll_during_buffer_fill(self):
        """Should return a valid snapshot even before buffer is full."""
        engine = make_engine()
        # Add just a few samples
        chunk = EEGChunk(samples=np.random.randn(4, 4) * 5.0)
        engine.add_chunk(chunk)
        snap = engine.compute()
        assert snap is not None
        assert snap.calibrating is True
        assert 0.0 <= snap.focus <= 1.0
        assert 0.0 <= snap.calm <= 1.0

    def test_beta_dominant_increases_focus(self):
        """Beta-dominant signal (18 Hz) should produce higher focus than alpha-dominant."""
        # Beta-dominant
        engine_beta = make_engine()
        for chunk in generate_band_dominant_chunk(18.0):
            engine_beta.add_chunk(chunk)
        snap_beta = engine_beta.compute()

        # Alpha-dominant
        engine_alpha = make_engine()
        for chunk in generate_band_dominant_chunk(10.0):
            engine_alpha.add_chunk(chunk)
        snap_alpha = engine_alpha.compute()

        # Beta should produce higher focus
        assert snap_beta.focus > snap_alpha.focus

    def test_alpha_dominant_increases_calm(self):
        """Alpha-dominant signal (10 Hz) should produce higher calm than beta-dominant."""
        # Alpha-dominant
        engine_alpha = make_engine()
        for chunk in generate_band_dominant_chunk(10.0):
            engine_alpha.add_chunk(chunk)
        snap_alpha = engine_alpha.compute()

        # Beta-dominant
        engine_beta = make_engine()
        for chunk in generate_band_dominant_chunk(18.0):
            engine_beta.add_chunk(chunk)
        snap_beta = engine_beta.compute()

        # Alpha should produce higher calm
        assert snap_alpha.calm > snap_beta.calm

    def test_all_bands_present_in_snapshot(self):
        """Snapshot should contain all 5 frequency bands."""
        engine = make_engine()
        for chunk in generate_band_dominant_chunk(10.0):
            engine.add_chunk(chunk)
        snap = engine.compute()
        expected_bands = {"delta", "theta", "alpha", "beta", "gamma"}
        assert set(snap.bands.keys()) == expected_bands

    def test_waveforms_present_when_ready(self):
        """Waveforms should be present in snapshot when buffer is full."""
        engine = make_engine()
        for chunk in generate_band_dominant_chunk(10.0):
            engine.add_chunk(chunk)
        snap = engine.compute()
        assert snap.waveforms is not None
        assert len(snap.waveforms) == 4  # 4 channels

    def test_spectrum_present_when_ready(self):
        """Spectrum should be present in snapshot when buffer is full."""
        engine = make_engine()
        for chunk in generate_band_dominant_chunk(10.0):
            engine.add_chunk(chunk)
        snap = engine.compute()
        assert snap.spectrum is not None
        assert "freqs" in snap.spectrum
        assert "power" in snap.spectrum

    def test_signal_quality_range(self):
        """Signal quality should be between 0 and 1."""
        engine = make_engine()
        for chunk in generate_band_dominant_chunk(10.0):
            engine.add_chunk(chunk)
        snap = engine.compute()
        assert 0.0 <= snap.signal_quality <= 1.0
