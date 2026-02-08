"""DemoBackend: synthetic data generator for testing without hardware."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import AsyncIterator

import numpy as np

from config import HardwareConfig
from .base import HardwareBackend, EEGChunk

logger = logging.getLogger(__name__)


class DemoBackend(HardwareBackend):
    """Generates synthetic EEG with sinusoidal modulation of band amplitudes.

    Focus modulation period: 45s
    Calm modulation period: 60s
    """

    def __init__(self, config: HardwareConfig) -> None:
        self._config = config
        self._t = 0.0
        self._dt = 1.0 / 256.0
        self._start_time: float = 0.0

    async def configure(self) -> None:
        logger.info("Demo backend configured (synthetic data)")

    async def connect(self) -> None:
        self._start_time = time.time()
        logger.info("Demo backend connected (no hardware)")

    async def disconnect(self) -> None:
        logger.info("Demo backend disconnected")

    async def stream(self) -> AsyncIterator[EEGChunk]:
        """Yield synthetic EEG chunks at ~256 Hz (4 samples per batch)."""
        n_channels = self._config.channel_map.n_channels

        while True:
            elapsed = time.time() - self._start_time

            # Slow sinusoidal modulation of amplitude ratios
            focus_mod = 0.5 + 0.5 * np.sin(2.0 * np.pi * elapsed / 45.0)
            calm_mod = 0.5 + 0.5 * np.sin(2.0 * np.pi * elapsed / 60.0 + 1.0)

            # Scale band amplitudes based on modulation
            beta_amp = 2.0 + 6.0 * focus_mod * (1.0 - 0.5 * calm_mod)
            alpha_amp = 5.0 + 10.0 * calm_mod * (1.0 - 0.3 * focus_mod)
            theta_amp = 3.0 + 5.0 * calm_mod * 0.7
            delta_amp = 6.0 + 3.0 * (1.0 - focus_mod)
            gamma_amp = 0.5 + 1.5 * focus_mod

            # Generate 4 samples of synthetic EEG
            samples = np.zeros((4, n_channels), dtype=np.float64)
            for i in range(4):
                tt = self._t + i * self._dt
                for ch in range(n_channels):
                    phase = ch * 0.5
                    ch_scale = 1.0 + 0.1 * np.sin(ch * 1.3 + elapsed * 0.1)
                    samples[i, ch] = ch_scale * (
                        delta_amp * np.sin(2.0 * np.pi * 2.0 * tt + phase)
                        + theta_amp * np.sin(2.0 * np.pi * 6.0 * tt + phase)
                        + alpha_amp * np.sin(2.0 * np.pi * 10.0 * tt + phase)
                        + beta_amp * np.sin(2.0 * np.pi * 18.0 * tt + phase)
                        + gamma_amp * np.sin(2.0 * np.pi * 40.0 * tt + phase)
                        + np.random.randn() * 1.5
                    )
            self._t += 4 * self._dt

            yield EEGChunk(
                samples=samples,
                timestamp=time.time(),
                sample_rate=256.0,
                channel_names=list(self._config.channel_map.names[:n_channels]),
            )

            # ~256 samples/sec = sleep ~15.6ms per 4-sample batch
            await asyncio.sleep(self._dt * 4)
