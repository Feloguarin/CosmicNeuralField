"""Central configuration for the CosmicNeuralField system.

All tunable constants live here as frozen dataclasses so every component
receives its config slice via constructor injection — no globals.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Dict, List, Tuple


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class BackendType(enum.Enum):
    """Supported hardware backends."""
    BRAINFLOW = "brainflow"
    CUSTOM_BLE = "custom_ble"
    DEMO = "demo"


class BoardPreset(enum.Enum):
    """Board presets mapped to BrainFlow BoardIds."""
    MUSE_S = "muse_s"
    CYTON = "cyton"
    GANGLION = "ganglion"


# ---------------------------------------------------------------------------
# Band definitions
# ---------------------------------------------------------------------------

# (low_hz, high_hz) tuples — narrowed beta to avoid muscle artifact
BandDefinition = Tuple[float, float]

DEFAULT_BANDS: Dict[str, BandDefinition] = {
    "delta": (1.0, 4.0),
    "theta": (4.0, 8.0),
    "alpha": (8.0, 13.0),
    "beta": (13.0, 22.0),
    "gamma": (30.0, 50.0),
}


# ---------------------------------------------------------------------------
# Channel map
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ChannelMap:
    """Maps electrode positions to channel indices for a given device."""
    names: Tuple[str, ...] = ("TP9", "AF7", "AF8", "TP10")
    n_channels: int = 4

    # Convenience indices for Muse S 4-channel layout
    TP9: int = 0
    AF7: int = 1
    AF8: int = 2
    TP10: int = 3

    @property
    def frontal(self) -> List[int]:
        return [self.AF7, self.AF8]

    @property
    def temporal(self) -> List[int]:
        return [self.TP9, self.TP10]


# ---------------------------------------------------------------------------
# Config dataclasses
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ProcessingConfig:
    """Signal processing parameters."""
    sample_rate: float = 256.0
    buffer_size: int = 256  # 1 second at 256 Hz
    bands: Dict[str, BandDefinition] = field(default_factory=lambda: dict(DEFAULT_BANDS))

    # Filter parameters
    bandpass_low: float = 1.0
    bandpass_high: float = 45.0
    bandpass_order: int = 3
    notch_freq: float = 60.0  # 50 for EU/Asia, 60 for Americas
    notch_q: float = 15.0

    # Artifact thresholds
    amplitude_threshold: float = 150.0  # uV
    amplitude_reject_ratio: float = 0.30
    flatline_std_threshold: float = 0.03
    min_clean_channels: int = 2
    spike_p99_threshold: float = 1000.0
    spike_p99_fallback: float = 1500.0

    # Signal quality
    quality_std_low: float = 0.20
    quality_std_high: float = 250.0

    # Scoring
    adaptive_history: int = 900
    adaptive_min_samples: int = 25
    score_ema_alpha_min: float = 0.10
    score_ema_alpha_max: float = 0.45

    # Focus/Calm weights
    frontal_weight: float = 0.6
    temporal_weight: float = 0.4
    calm_relax_weight: float = 0.50
    calm_faa_weight: float = 0.20
    calm_theta_weight: float = 0.30
    adaptive_blend: float = 0.40  # weight of adaptive score in final blend


@dataclass(frozen=True)
class CalibrationConfig:
    """Calibration parameters."""
    duration: float = 15.0  # seconds
    max_duration: float = 45.0  # seconds (with extensions)
    extension_step: float = 5.0  # seconds per extension
    min_quality: float = 0.55
    min_good_samples: int = 20
    min_zscore_samples: int = 12
    mad_scale: float = 1.4826  # MAD → std conversion factor
    min_std: float = 0.1  # floor for baseline std


@dataclass(frozen=True)
class HardwareConfig:
    """Hardware/BLE connection parameters."""
    backend: BackendType = BackendType.DEMO
    board: BoardPreset = BoardPreset.MUSE_S
    serial_port: str = ""
    device_name_filter: str = "MuseS"

    # BLE timing
    scan_timeout: float = 15.0
    scan_interval: float = 2.0
    connect_timeout: float = 30.0
    keepalive_interval: float = 5.0
    retry_initial: float = 2.0
    retry_max: float = 30.0
    stream_start_timeout: float = 4.0

    # Channel config
    channel_map: ChannelMap = field(default_factory=ChannelMap)


@dataclass(frozen=True)
class ServerConfig:
    """WebSocket + OSC server parameters."""
    ws_port: int = 8765
    broadcast_fps: int = 60

    # OSC (optional)
    osc_enabled: bool = False
    osc_ip: str = "127.0.0.1"
    osc_port: int = 7000

    # Status logging
    status_log_interval: float = 5.0

    @property
    def broadcast_interval(self) -> float:
        return 1.0 / self.broadcast_fps


@dataclass(frozen=True)
class AppConfig:
    """Top-level application configuration."""
    hardware: HardwareConfig = field(default_factory=HardwareConfig)
    processing: ProcessingConfig = field(default_factory=ProcessingConfig)
    calibration: CalibrationConfig = field(default_factory=CalibrationConfig)
    server: ServerConfig = field(default_factory=ServerConfig)
    duration: float = 600.0  # seconds (10 minutes)
    open_browser: bool = True
