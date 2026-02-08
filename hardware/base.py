"""Abstract base class for hardware backends and the EEGChunk data container."""

from __future__ import annotations

import abc
from dataclasses import dataclass, field
from typing import AsyncIterator, List

import numpy as np


@dataclass
class EEGChunk:
    """A chunk of EEG data from any backend.

    Attributes:
        samples: Array of shape (n_samples, n_channels) in microvolts.
        timestamp: Unix timestamp of the first sample.
        sample_rate: Sampling rate in Hz.
        channel_names: Electrode position names.
    """
    samples: np.ndarray  # (n_samples, n_channels) float64, µV
    timestamp: float = 0.0
    sample_rate: float = 256.0
    channel_names: List[str] = field(default_factory=lambda: ["TP9", "AF7", "AF8", "TP10"])


class HardwareBackend(abc.ABC):
    """Abstract base class for EEG hardware backends.

    Lifecycle: configure() -> connect() -> stream() -> disconnect()
    """

    @abc.abstractmethod
    async def configure(self) -> None:
        """Prepare the backend (load drivers, validate config)."""

    @abc.abstractmethod
    async def connect(self) -> None:
        """Establish connection to the device."""

    @abc.abstractmethod
    async def disconnect(self) -> None:
        """Cleanly disconnect from the device."""

    @abc.abstractmethod
    async def stream(self) -> AsyncIterator[EEGChunk]:
        """Async generator that yields EEGChunks.

        Yields chunks at approximately the device's native rate.
        """
        yield  # type: ignore  # pragma: no cover
