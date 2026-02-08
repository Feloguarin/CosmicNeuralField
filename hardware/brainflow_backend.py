"""BrainFlowBackend: adapter for BrainFlow-supported boards (Muse S, OpenBCI)."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import AsyncIterator

import numpy as np

from config import HardwareConfig, BoardPreset
from .base import HardwareBackend, EEGChunk

logger = logging.getLogger(__name__)

try:
    from brainflow.board_shim import BoardShim, BrainFlowInputParams, BoardIds
    HAS_BRAINFLOW = True
except ImportError:
    HAS_BRAINFLOW = False


# Map our BoardPreset enum to BrainFlow BoardIds
_BOARD_MAP = {}
if HAS_BRAINFLOW:
    _BOARD_MAP = {
        BoardPreset.MUSE_S: BoardIds.MUSE_S_BOARD,
        BoardPreset.CYTON: BoardIds.CYTON_BOARD,
        BoardPreset.GANGLION: BoardIds.GANGLION_BOARD,
    }


class BrainFlowBackend(HardwareBackend):
    """BrainFlow adapter supporting Muse S, OpenBCI Cyton/Ganglion."""

    def __init__(self, config: HardwareConfig) -> None:
        if not HAS_BRAINFLOW:
            raise ImportError("brainflow is not installed: pip install brainflow")
        self._config = config
        self._board: BoardShim | None = None
        self._board_id: int = _BOARD_MAP.get(config.board, BoardIds.MUSE_S_BOARD).value
        self._eeg_channels: list[int] = []
        self._sample_rate: float = 256.0
        self._channel_names: list[str] = list(config.channel_map.names)

    async def configure(self) -> None:
        params = BrainFlowInputParams()
        if self._config.serial_port:
            params.serial_port = self._config.serial_port

        self._board = BoardShim(self._board_id, params)
        self._eeg_channels = BoardShim.get_eeg_channels(self._board_id)
        self._sample_rate = float(BoardShim.get_sampling_rate(self._board_id))
        logger.info(
            "BrainFlow configured: board=%d, eeg_channels=%s, rate=%.0f Hz",
            self._board_id, self._eeg_channels, self._sample_rate,
        )

    async def connect(self) -> None:
        if self._board is None:
            raise RuntimeError("configure() must be called before connect()")
        self._board.prepare_session()
        self._board.start_stream(45000)  # ~3 min ring buffer
        logger.info("BrainFlow session started")

    async def disconnect(self) -> None:
        if self._board is not None:
            try:
                self._board.stop_stream()
                self._board.release_session()
            except Exception as exc:
                logger.warning("BrainFlow disconnect error: %s", exc)
            self._board = None
        logger.info("BrainFlow session released")

    async def stream(self) -> AsyncIterator[EEGChunk]:
        """Poll BrainFlow ring buffer at ~64 Hz, yield EEGChunks."""
        if self._board is None:
            raise RuntimeError("connect() must be called before stream()")

        poll_interval = 1.0 / 64.0  # ~64 Hz polling

        while True:
            data = self._board.get_board_data()  # clears buffer
            n_samples = data.shape[1]

            if n_samples > 0:
                # Extract EEG channels and transpose to (n_samples, n_channels)
                eeg_data = data[self._eeg_channels, :].T
                # Limit to configured channel count
                n_ch = min(eeg_data.shape[1], self._config.channel_map.n_channels)
                eeg_data = eeg_data[:, :n_ch].astype(np.float64)

                yield EEGChunk(
                    samples=eeg_data,
                    timestamp=time.time(),
                    sample_rate=self._sample_rate,
                    channel_names=self._channel_names[:n_ch],
                )

            await asyncio.sleep(poll_interval)
