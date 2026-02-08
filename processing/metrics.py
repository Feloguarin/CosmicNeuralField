"""MetricsEngine: orchestrates the full EEG processing pipeline.

Owns ring buffers, FilterPipeline, PSDComputer, ArtifactDetector, and
CalibrationFSM.  Accepts EEGChunks and produces MetricsSnapshots.
"""

from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import numpy as np

from config import ProcessingConfig, CalibrationConfig, ChannelMap
from hardware.base import EEGChunk
from .pipeline import FilterPipeline
from .psd import PSDComputer
from .artifacts import ArtifactDetector
from .calibration import CalibrationFSM


@dataclass
class MetricsSnapshot:
    """Result of a single processing cycle."""
    bands: Dict[str, float]
    raw: List[float]
    focus: float
    calm: float
    calibrating: bool
    calibration_progress: float
    artifact_channels: List[int]
    signal_quality: float
    waveforms: Optional[Dict[str, List[float]]] = None
    spectrum: Optional[Dict[str, object]] = None


class MetricsEngine:
    """Orchestrates the full EEG processing pipeline.

    Usage::

        engine = MetricsEngine(proc_cfg, cal_cfg, channel_map)
        engine.add_chunk(chunk)
        snapshot = engine.compute()
    """

    def __init__(
        self,
        processing: ProcessingConfig,
        calibration: CalibrationConfig,
        channel_map: ChannelMap,
    ) -> None:
        self._proc = processing
        self._channel_map = channel_map
        self.n_channels = channel_map.n_channels

        self.buffers = [
            deque(maxlen=processing.buffer_size) for _ in range(self.n_channels)
        ]

        self._pipeline = FilterPipeline(processing)
        self._psd = PSDComputer(processing)
        self._artifacts = ArtifactDetector(processing)
        self._calibration = CalibrationFSM(calibration)

        self._focus_history: deque = deque(maxlen=processing.adaptive_history)
        self._calm_history: deque = deque(maxlen=processing.adaptive_history)
        self._focus_ema = 0.5
        self._calm_ema = 0.5
        self._last_valid_result: Optional[dict] = None

    @property
    def calibration(self) -> CalibrationFSM:
        return self._calibration

    def add_chunk(self, chunk: EEGChunk) -> None:
        """Buffer incoming EEG samples. chunk.samples shape: (n_samples, n_channels)."""
        for sample in chunk.samples:
            for ch in range(min(self.n_channels, len(sample))):
                self.buffers[ch].append(sample[ch])

    def is_ready(self) -> bool:
        return all(len(b) >= self._proc.buffer_size for b in self.buffers)

    def compute(self) -> MetricsSnapshot:
        """Run the full pipeline and return a MetricsSnapshot."""
        if not self.is_ready():
            return self._pre_roll_snapshot()

        band_powers, artifact_channels, per_channel_std = self._compute_channel_powers()
        clean_channels = [ch for ch in range(self.n_channels) if ch not in artifact_channels]
        n_clean = len(clean_channels)
        signal_quality = self._artifacts.compute_signal_quality(per_channel_std, artifact_channels)

        # Waveform data for the visualization panel (last 256 samples per channel)
        waveforms = self._extract_waveforms()
        spectrum = self._extract_spectrum(clean_channels)

        if n_clean < self._proc.min_clean_channels:
            return self._fallback_snapshot(
                band_powers, artifact_channels, per_channel_std,
                signal_quality, n_clean, waveforms, spectrum,
            )

        avg_bands_relative, bp = self._average_clean_bands(band_powers, clean_channels)

        focus_log = self._compute_focus(bp, clean_channels)
        calm_composite, frontal_alpha_avg = self._compute_calm(bp, clean_channels)

        progress = self._calibration.update(
            focus_log, calm_composite, frontal_alpha_avg,
            signal_quality, n_clean,
        )

        focus_score, calm_score = self._normalize_scores(focus_log, calm_composite)

        # Adaptive percentile blending
        focus_adapt = self._adaptive_score(focus_log, self._focus_history)
        calm_adapt = self._adaptive_score(calm_composite, self._calm_history)
        blend = self._proc.adaptive_blend
        if focus_adapt is not None:
            focus_score = (1.0 - blend) * focus_score + blend * focus_adapt
        if calm_adapt is not None:
            calm_score = (1.0 - blend) * calm_score + blend * calm_adapt

        focus_score, calm_score = self._smooth_scores(focus_score, calm_score, signal_quality)

        result = MetricsSnapshot(
            bands=avg_bands_relative,
            raw=per_channel_std,
            focus=round(focus_score, 4),
            calm=round(calm_score, 4),
            calibrating=self._calibration.is_calibrating,
            calibration_progress=round(progress, 4),
            artifact_channels=artifact_channels,
            signal_quality=round(signal_quality, 4),
            waveforms=waveforms,
            spectrum=spectrum,
        )
        self._last_valid_result = {
            "bands": dict(result.bands),
            "focus": result.focus,
            "calm": result.calm,
        }
        return result

    # -- Pre-roll (buffer filling) -------------------------------------------

    def _pre_roll_snapshot(self) -> MetricsSnapshot:
        """Emit a lightweight frame while the PSD buffer is filling."""
        self._calibration.ensure_started()

        min_fill = min((len(b) for b in self.buffers), default=0)
        fill_ratio = max(0.0, min(1.0, min_fill / float(self._proc.buffer_size)))
        cal_progress = self._calibration.progress()

        per_channel_raw: List[float] = []
        for b in self.buffers:
            if len(b) >= 2:
                per_channel_raw.append(float(np.std(np.asarray(b, dtype=np.float32))))
            elif len(b) == 1:
                per_channel_raw.append(float(abs(b[-1])))
            else:
                per_channel_raw.append(0.0)

        base = 0.04 + 0.16 * fill_ratio
        return MetricsSnapshot(
            bands={
                "delta": round(base * 1.10, 4),
                "theta": round(base * 0.95, 4),
                "alpha": round(base * 1.20, 4),
                "beta": round(base * 0.85, 4),
                "gamma": round(base * 0.55, 4),
            },
            raw=per_channel_raw,
            focus=round(0.12 + 0.30 * fill_ratio, 4),
            calm=round(0.30 + 0.35 * (1.0 - fill_ratio), 4),
            calibrating=True,
            calibration_progress=round(max(cal_progress, fill_ratio), 4),
            artifact_channels=[],
            signal_quality=round(fill_ratio, 4),
        )

    # -- Per-channel PSD + artifact detection --------------------------------

    def _compute_channel_powers(self):
        """Compute per-channel PSD with preprocessing. Returns (band_powers, artifacts, stds)."""
        cfg = self._proc
        band_powers = [{} for _ in range(self.n_channels)]
        per_channel_std: List[float] = []
        exceed_ratios: List[float] = []
        p99_vals: List[float] = []

        for ch in range(self.n_channels):
            raw_signal = np.array(self.buffers[ch], dtype=np.float64)
            signal = self._pipeline.apply(raw_signal)

            per_channel_std.append(float(np.std(signal)))
            exceed_ratios.append(float(np.mean(np.abs(signal) > cfg.amplitude_threshold)))
            p99_vals.append(float(np.percentile(np.abs(signal), 99)))

            freqs, psd = self._psd.compute(signal)
            band_powers[ch] = self._psd.all_band_powers(freqs, psd)

        artifact_channels = self._artifacts.detect_artifacts(
            per_channel_std, exceed_ratios, p99_vals, self.n_channels,
        )
        return band_powers, artifact_channels, per_channel_std

    # -- Clean channel averaging ---------------------------------------------

    def _average_clean_bands(self, band_powers, clean_channels):
        epsilon = 1e-10
        artifact_set = set(range(self.n_channels)) - set(clean_channels)

        avg_bands: Dict[str, float] = {}
        for name in self._proc.bands:
            clean_vals = [band_powers[ch][name] for ch in clean_channels]
            total = sum(clean_vals)
            avg_bands[name] = float(np.mean(clean_vals)) if total > 0 else 0.0

        total_avg = sum(avg_bands.values())
        if total_avg > epsilon:
            avg_bands_relative = {name: val / total_avg for name, val in avg_bands.items()}
        else:
            avg_bands_relative = {name: 0.0 for name in self._proc.bands}

        def bp(ch: int, band: str) -> float:
            return 0.0 if ch in artifact_set else band_powers[ch][band]

        return avg_bands_relative, bp

    # -- Focus metric --------------------------------------------------------

    def _compute_focus(self, bp, clean_channels) -> float:
        """Pope et al. engagement index: beta / (alpha + theta).
        Frontal weighted 60%, temporal 40%.
        """
        epsilon = 1e-10
        cm = self._channel_map
        clean_frontal = [ch for ch in cm.frontal if ch in clean_channels]
        clean_temporal = [ch for ch in cm.temporal if ch in clean_channels]

        if clean_frontal:
            f_beta = np.mean([bp(ch, "beta") for ch in clean_frontal])
            f_alpha = np.mean([bp(ch, "alpha") for ch in clean_frontal])
            f_theta = np.mean([bp(ch, "theta") for ch in clean_frontal])
            frontal_engagement = f_beta / max(f_alpha + f_theta, epsilon)
        else:
            frontal_engagement = 0.0

        if clean_temporal:
            t_beta = np.mean([bp(ch, "beta") for ch in clean_temporal])
            t_alpha = np.mean([bp(ch, "alpha") for ch in clean_temporal])
            t_theta = np.mean([bp(ch, "theta") for ch in clean_temporal])
            temporal_engagement = t_beta / max(t_alpha + t_theta, epsilon)
        else:
            temporal_engagement = 0.0

        fw = self._proc.frontal_weight
        tw = self._proc.temporal_weight
        if clean_frontal and clean_temporal:
            raw_engagement = fw * frontal_engagement + tw * temporal_engagement
        elif clean_frontal:
            raw_engagement = frontal_engagement
        elif clean_temporal:
            raw_engagement = temporal_engagement
        else:
            raw_engagement = epsilon

        return float(np.log10(max(raw_engagement, epsilon)))

    # -- Calm metric ---------------------------------------------------------

    def _compute_calm(self, bp, clean_channels):
        """Composite relaxation: 50% alpha/beta, 20% FAA, 30% theta gated by alpha.
        Returns (calm_composite, frontal_alpha_avg).
        """
        epsilon = 1e-10
        cm = self._channel_map
        cfg = self._proc
        clean_frontal = [ch for ch in cm.frontal if ch in clean_channels]
        clean_temporal = [ch for ch in cm.temporal if ch in clean_channels]

        # Alpha/beta ratio
        if clean_temporal:
            temporal_relax = np.mean([bp(ch, "alpha") for ch in clean_temporal]) / max(
                np.mean([bp(ch, "beta") for ch in clean_temporal]), epsilon)
        else:
            temporal_relax = 1.0

        if clean_frontal:
            frontal_relax = np.mean([bp(ch, "alpha") for ch in clean_frontal]) / max(
                np.mean([bp(ch, "beta") for ch in clean_frontal]), epsilon)
        else:
            frontal_relax = 1.0

        if clean_temporal and clean_frontal:
            raw_relax = cfg.frontal_weight * frontal_relax + cfg.temporal_weight * temporal_relax
        elif clean_temporal:
            raw_relax = temporal_relax
        elif clean_frontal:
            raw_relax = frontal_relax
        else:
            raw_relax = 1.0

        relax_log = np.log10(max(raw_relax, epsilon))

        # Frontal alpha asymmetry
        if cm.AF8 in clean_channels and cm.AF7 in clean_channels:
            faa = np.log(max(bp(cm.AF8, "alpha"), epsilon)) - np.log(max(bp(cm.AF7, "alpha"), epsilon))
            faa_norm = 1.0 / (1.0 + np.exp(-faa))
        else:
            faa_norm = 0.5

        # Theta gated by alpha
        frontal_alpha_avg = 0.0
        if clean_frontal:
            frontal_theta_avg = np.mean([bp(ch, "theta") for ch in clean_frontal])
            frontal_alpha_avg = np.mean([bp(ch, "alpha") for ch in clean_frontal])
            bl = self._calibration.baseline
            if self._calibration.is_complete:
                alpha_gate = min(frontal_alpha_avg / max(bl.alpha_baseline, epsilon), 1.0)
            else:
                alpha_gate = 0.5
            theta_gated = frontal_theta_avg * alpha_gate
        else:
            theta_gated = epsilon

        calm_composite = (
            cfg.calm_relax_weight * relax_log
            + cfg.calm_faa_weight * faa_norm
            + cfg.calm_theta_weight * np.log10(max(theta_gated, epsilon))
        )
        return calm_composite, frontal_alpha_avg

    # -- Score normalization + smoothing -------------------------------------

    def _normalize_scores(self, focus_log: float, calm_composite: float):
        bl = self._calibration.baseline
        if self._calibration.is_calibrating:
            focus_score = max(0.0, min(1.0, (focus_log + 2.0) / 2.5))
            calm_score = max(0.0, min(1.0, (calm_composite + 1.5) / 4.0))
        elif bl.use_zscore:
            focus_z = (focus_log - bl.focus_mean) / bl.focus_std
            focus_score = max(0.0, min(1.0, focus_z * 0.25 + 0.5))
            calm_z = (calm_composite - bl.calm_mean) / bl.calm_std
            calm_score = max(0.0, min(1.0, calm_z * 0.25 + 0.5))
        else:
            focus_score = max(0.0, min(1.0, (focus_log + 2.0) / 2.5))
            calm_score = max(0.0, min(1.0, (calm_composite + 1.5) / 4.0))
        return focus_score, calm_score

    def _adaptive_score(self, value: float, history: deque) -> Optional[float]:
        history.append(float(value))
        if len(history) < self._proc.adaptive_min_samples:
            return None
        arr = np.asarray(history, dtype=np.float64)
        lo = float(np.percentile(arr, 10))
        hi = float(np.percentile(arr, 90))
        span = max(hi - lo, 1e-6)
        return max(0.0, min(1.0, (value - lo) / span))

    def _smooth_scores(self, focus_score: float, calm_score: float, signal_quality: float):
        q = max(0.0, min(1.0, float(signal_quality)))
        cfg = self._proc
        alpha = cfg.score_ema_alpha_min + (cfg.score_ema_alpha_max - cfg.score_ema_alpha_min) * q
        self._focus_ema = (1.0 - alpha) * self._focus_ema + alpha * float(focus_score)
        self._calm_ema = (1.0 - alpha) * self._calm_ema + alpha * float(calm_score)
        return self._focus_ema, self._calm_ema

    # -- Fallback snapshot (too few clean channels) --------------------------

    def _fallback_snapshot(
        self, band_powers, artifact_channels, per_channel_std,
        signal_quality, n_clean, waveforms, spectrum,
    ) -> MetricsSnapshot:
        epsilon = 1e-10
        cal_progress = self._calibration.progress()

        # Best-effort: derive relative bands from all channels
        avg_all: Dict[str, float] = {}
        for name in self._proc.bands:
            vals = [band_powers[ch][name] for ch in range(self.n_channels)]
            avg_all[name] = float(np.mean(vals)) if vals else 0.0
        total_all = sum(avg_all.values())
        if total_all > epsilon:
            rel_all = {name: round(val / total_all, 4) for name, val in avg_all.items()}
        else:
            rel_all = {"delta": 0.24, "theta": 0.20, "alpha": 0.26, "beta": 0.19, "gamma": 0.11}

        if self._last_valid_result is not None:
            held = self._last_valid_result
            held_bands = {
                name: round(max(0.0, val * 0.985), 4)
                for name, val in held["bands"].items()
            }
            held_focus = round(max(0.0, min(1.0, held["focus"] * 0.99)), 4)
            held_calm = round(max(0.0, min(1.0, held["calm"] * 0.995)), 4)
            return MetricsSnapshot(
                bands={
                    name: round(0.7 * held_bands[name] + 0.3 * rel_all[name], 4)
                    for name in self._proc.bands
                },
                raw=per_channel_std,
                focus=held_focus,
                calm=held_calm,
                calibrating=self._calibration.is_calibrating,
                calibration_progress=round(cal_progress, 4),
                artifact_channels=artifact_channels,
                signal_quality=round(signal_quality, 4),
                waveforms=waveforms,
                spectrum=spectrum,
            )

        return MetricsSnapshot(
            bands=rel_all,
            raw=per_channel_std,
            focus=0.2,
            calm=0.55,
            calibrating=self._calibration.is_calibrating,
            calibration_progress=round(cal_progress, 4),
            artifact_channels=artifact_channels,
            signal_quality=round(signal_quality, 4),
            waveforms=waveforms,
            spectrum=spectrum,
        )

    # -- Waveform / spectrum extraction for visualization --------------------

    def _extract_waveforms(self) -> Dict[str, List[float]]:
        """Extract last 256 samples per channel for waveform display."""
        result = {}
        n_samples = min(256, min(len(b) for b in self.buffers))
        for ch in range(self.n_channels):
            buf = list(self.buffers[ch])
            result[self._channel_map.names[ch]] = buf[-n_samples:]
        return result

    def _extract_spectrum(self, clean_channels: list) -> Optional[Dict]:
        """Compute averaged PSD across clean channels for spectrum display."""
        if not clean_channels:
            return None
        # Use first clean channel for representative spectrum
        ch = clean_channels[0]
        signal = np.array(self.buffers[ch], dtype=np.float64)
        signal = self._pipeline.apply(signal)
        freqs, psd = self._psd.compute(signal)
        # Only return 1-50 Hz range
        mask = (freqs >= 1.0) & (freqs <= 50.0)
        return {
            "freqs": freqs[mask].tolist(),
            "power": psd[mask].tolist(),
        }
