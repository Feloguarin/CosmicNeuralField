"""TypedDict message schemas for WebSocket communication.

Documents the exact JSON format the browser expects.
"""

from __future__ import annotations

from typing import Dict, List, Optional, TypedDict


class StatusMessage(TypedDict, total=False):
    """Connection lifecycle message."""
    type: str  # always "status"
    state: str  # scanning | found | connecting | initializing | calibrating | streaming | demo | reconnecting | shutdown
    progress: float  # scan progress 0-1
    calibration_progress: float
    device: str
    retry_in: float


class EEGMessage(TypedDict, total=False):
    """Brain data message sent at ~30fps."""
    type: str  # always "eeg"
    bands: Dict[str, float]  # delta/theta/alpha/beta/gamma relative powers
    raw: List[float]  # per-channel std
    focus: float  # 0-1
    calm: float  # 0-1
    calibrating: bool
    calibration_progress: float  # 0-1
    artifact_channels: List[int]
    signal_quality: float  # 0-1
    mode: str  # "live" | "demo"
    # New optional fields for enhanced visualization
    waveforms: Optional[Dict[str, List[float]]]  # channel_name -> samples
    spectrum: Optional[Dict[str, object]]  # {freqs: [...], power: [...]}
