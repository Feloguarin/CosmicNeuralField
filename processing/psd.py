"""PSDComputer: Welch PSD estimation and band power integration."""

from __future__ import annotations

import numpy as np

from config import ProcessingConfig

try:
    from scipy.signal import welch as scipy_welch
    from scipy.integrate import simpson
    HAS_SCIPY = True
except ImportError:
    HAS_SCIPY = False


class PSDComputer:
    """Computes power spectral density and integrates band power."""

    def __init__(self, config: ProcessingConfig) -> None:
        self._config = config

    def compute(self, signal: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """Compute PSD using Welch's method (or FFT fallback).

        Returns (freqs, psd) arrays.
        """
        cfg = self._config

        if not HAS_SCIPY:
            signal = signal - np.mean(signal)
            window = np.hanning(len(signal))
            windowed = signal * window
            spectrum = np.abs(np.fft.rfft(windowed)) ** 2
            freqs = np.fft.rfftfreq(len(signal), 1.0 / cfg.sample_rate)
            return freqs, spectrum

        freqs, psd = scipy_welch(
            signal,
            fs=cfg.sample_rate,
            window="hamming",
            nperseg=128,
            noverlap=64,
            nfft=max(128, 256),
        )
        return freqs, psd

    def band_power(self, freqs: np.ndarray, psd: np.ndarray, low: float, high: float) -> float:
        """Integrate PSD between low and high Hz via Simpson's rule (or trapz fallback)."""
        mask = (freqs >= low) & (freqs <= high)
        if not np.any(mask):
            return 0.0
        if HAS_SCIPY:
            return float(simpson(psd[mask], x=freqs[mask]))
        return float(np.trapz(psd[mask], freqs[mask]))

    def all_band_powers(self, freqs: np.ndarray, psd: np.ndarray) -> dict[str, float]:
        """Compute power for all configured bands."""
        return {
            name: self.band_power(freqs, psd, lo, hi)
            for name, (lo, hi) in self._config.bands.items()
        }
