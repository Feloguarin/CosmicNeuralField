"""FilterPipeline: DC removal, bandpass, and notch filtering for EEG signals."""

from __future__ import annotations

import logging

import numpy as np

from config import ProcessingConfig

logger = logging.getLogger(__name__)

try:
    from scipy.signal import butter, sosfilt, iirnotch, lfilter
    HAS_SCIPY = True
except ImportError:
    HAS_SCIPY = False


class FilterPipeline:
    """Applies DC removal, Butterworth bandpass (1-45 Hz), and IIR notch filtering."""

    def __init__(self, config: ProcessingConfig) -> None:
        self._config = config
        self._bp_sos = None
        self._notch_b = None
        self._notch_a = None

        if HAS_SCIPY:
            try:
                self._bp_sos = butter(
                    config.bandpass_order,
                    (config.bandpass_low, config.bandpass_high),
                    btype="bandpass",
                    fs=config.sample_rate,
                    output="sos",
                )
                self._notch_b, self._notch_a = iirnotch(
                    config.notch_freq,
                    config.notch_q,
                    fs=config.sample_rate,
                )
            except Exception as exc:
                logger.warning("Could not initialize EEG filters: %s", exc)
                self._bp_sos = None
                self._notch_b = None
                self._notch_a = None

    def apply(self, signal: np.ndarray) -> np.ndarray:
        """Apply DC removal + bandpass + notch to a 1-D signal array.

        Returns the filtered signal, or the DC-removed signal if scipy
        is unavailable or the signal is too short.
        """
        signal = signal - np.mean(signal)

        if not HAS_SCIPY or self._bp_sos is None or len(signal) < 64:
            return signal

        try:
            filtered = sosfilt(self._bp_sos, signal)
            if self._notch_b is not None and self._notch_a is not None:
                filtered = lfilter(self._notch_b, self._notch_a, filtered)
            return filtered
        except Exception:
            return signal
