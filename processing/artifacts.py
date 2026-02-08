"""ArtifactDetector: multi-criteria artifact detection and channel rejection."""

from __future__ import annotations

from typing import List

import numpy as np

from config import ProcessingConfig


class ArtifactDetector:
    """Detects artifacts in EEG channels and computes signal quality."""

    def __init__(self, config: ProcessingConfig) -> None:
        self._config = config

    def detect_artifacts(
        self,
        per_channel_std: List[float],
        exceed_ratios: List[float],
        p99_vals: List[float],
        n_channels: int,
    ) -> List[int]:
        """Return list of artifact channel indices using dynamic flatline + thresholds.

        Falls back to keeping the best half of channels when all are rejected.
        """
        cfg = self._config

        # Dynamic flatline threshold
        valid_std = [v for v in per_channel_std if np.isfinite(v) and v > 0]
        median_std = float(np.median(valid_std)) if valid_std else cfg.flatline_std_threshold
        dynamic_flatline = max(cfg.flatline_std_threshold, 0.08 * median_std)

        artifact_channels: List[int] = []
        for ch in range(n_channels):
            std_val = per_channel_std[ch]
            if (
                (not np.isfinite(std_val))
                or (std_val < dynamic_flatline)
                or (exceed_ratios[ch] > cfg.amplitude_reject_ratio)
                or (p99_vals[ch] > cfg.spike_p99_fallback)
            ):
                artifact_channels.append(ch)

        # Keep-best-channels fallback
        if len(artifact_channels) == n_channels and n_channels > 1:
            ranked = sorted(
                range(n_channels),
                key=lambda ch: (
                    exceed_ratios[ch],
                    p99_vals[ch],
                    abs(per_channel_std[ch] - median_std),
                ),
            )
            keep = set(ranked[: max(1, n_channels // 2)])
            artifact_channels = [ch for ch in range(n_channels) if ch not in keep]

        return artifact_channels

    def compute_signal_quality(
        self,
        per_channel_std: List[float],
        artifact_channels: List[int],
    ) -> float:
        """Continuous 0..1 quality score from artifact flags + channel variance."""
        if not per_channel_std:
            return 0.0

        cfg = self._config
        artifact_set = set(artifact_channels)
        scores = []

        for idx, std_val in enumerate(per_channel_std):
            score = 1.0
            if idx in artifact_set:
                score *= 0.50

            if std_val < cfg.quality_std_low:
                score *= max(0.0, std_val / cfg.quality_std_low)
            elif std_val > cfg.quality_std_high:
                score *= max(0.0, cfg.quality_std_high / std_val)

            scores.append(max(0.0, min(1.0, score)))

        return float(np.mean(scores))
