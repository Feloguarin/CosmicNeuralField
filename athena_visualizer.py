#!/usr/bin/env python3
"""
Muse S Athena → Brain Wave Visualizer
Streams EEG data from Athena via BLE, computes frequency band powers,
and broadcasts to a WebGL visualizer via WebSocket.

Also optionally sends OSC to MuseLab.
"""

import asyncio
import json
import logging
import time
import signal
import sys
import os
import webbrowser
from collections import deque

logger = logging.getLogger("athena")

import numpy as np
from bleak import BleakClient, BleakScanner, BleakError

try:
    import websockets
    # websockets < 13 uses websockets.serve directly
    # websockets >= 13 moved to websockets.asyncio.server.serve
    try:
        from websockets.asyncio.server import serve as ws_serve
    except (ImportError, ModuleNotFoundError):
        ws_serve = websockets.serve
except ImportError:
    logging.basicConfig()
    logger.error("Missing dependency: pip install websockets")
    sys.exit(1)

try:
    from scipy.signal import welch as scipy_welch, butter, sosfiltfilt, iirnotch, filtfilt
    from scipy.integrate import simpson
    HAS_SCIPY = True
except ImportError:
    HAS_SCIPY = False
    logging.basicConfig()
    logger.warning("scipy not found (pip install scipy). Welch PSD estimation unavailable.")

try:
    from pythonosc import udp_client
    HAS_OSC = True
except ImportError:
    HAS_OSC = False

# ---------------------------------------------------------------------------
# Configuration — all tunable constants in one place
# ---------------------------------------------------------------------------
WS_PORT = 8765
OSC_IP = "127.0.0.1"
OSC_PORT = 7000
STREAM_DURATION = 600          # seconds (10 minutes)
BLE_SCAN_TIMEOUT = 15.0        # seconds
BLE_SCAN_INTERVAL = 2.0        # seconds per scan round
BLE_CONNECT_TIMEOUT = 30.0     # seconds
BLE_KEEPALIVE_INTERVAL = 5.0   # seconds between keep-alive packets
BLE_RETRY_INITIAL = 2.0        # seconds (initial reconnect delay)
BLE_RETRY_MAX = 30.0           # seconds (max reconnect delay)
BROADCAST_FPS = 30             # WebSocket broadcast rate
STATUS_LOG_INTERVAL = 5.0      # seconds between status log messages
CALIBRATION_DURATION = 15.0    # seconds
CALIBRATION_MAX_DURATION = 45.0  # seconds (max with extensions)

# ---------------------------------------------------------------------------
# BLE UUIDs & Protocol (reused from athena_muselab.py)
# ---------------------------------------------------------------------------
CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"

CMD_HALT = bytes([0x02, 0x68, 0x0a])        # h\n
CMD_KEEP_ALIVE = bytes([0x02, 0x6b, 0x0a])  # k\n

def make_cmd(text):
    encoded = text.encode('utf-8')
    return bytes([len(encoded)]) + encoded

PACKET_HEADER_SIZE = 14
EEG_SCALE = 1450.0 / 16383.0

SENSORS = {
    0x11: {"type": "EEG", "n_channels": 4, "n_samples": 4, "rate": 256.0, "data_len": 28},
    0x12: {"type": "EEG", "n_channels": 8, "n_samples": 2, "rate": 256.0, "data_len": 28},
    0x34: {"type": "OPTICS", "n_channels": 4, "n_samples": 3, "rate": 64.0, "data_len": 30},
    0x47: {"type": "ACCGYRO", "n_channels": 6, "n_samples": 3, "rate": 52.0, "data_len": 36},
    0x88: {"type": "BATTERY", "n_channels": 1, "n_samples": 1, "rate": 0.2, "data_len": 188},
}

# ---------------------------------------------------------------------------
# Bit-level unpacking (reused from athena_muselab.py)
# ---------------------------------------------------------------------------
def bytes_to_bits(data_bytes, n_bytes):
    bits = []
    for byte in data_bytes[:n_bytes]:
        for bit_pos in range(8):
            bits.append((byte >> bit_pos) & 1)
    return bits

def extract_packed_int(bits, bit_start, bit_width):
    value = 0
    for bit_idx in range(bit_width):
        if bits[bit_start + bit_idx]:
            value |= 1 << bit_idx
    return value

def decode_eeg_data(data_bytes, n_channels):
    if len(data_bytes) < 28:
        return None
    n_samples = 4 if n_channels == 4 else 2
    bits = bytes_to_bits(data_bytes, 28)
    data = np.zeros((n_samples, n_channels), dtype=np.float32)
    for sample_idx in range(n_samples):
        for channel_idx in range(n_channels):
            bit_start = (sample_idx * n_channels + channel_idx) * 14
            int_value = extract_packed_int(bits, bit_start, 14)
            # Two's complement conversion for signed 14-bit ADC
            if int_value >= 8192:
                int_value -= 16384
            data[sample_idx, channel_idx] = int_value * EEG_SCALE
    return data

def parse_packet(payload):
    results = {"EEG": [], "ACCGYRO": [], "OPTICS": [], "BATTERY": []}
    offset = 0
    while offset + PACKET_HEADER_SIZE <= len(payload):
        pkt_len = payload[offset]
        if pkt_len == 0:
            offset += 1
            continue
        if offset + pkt_len > len(payload) or pkt_len < PACKET_HEADER_SIZE:
            break
        pkt_bytes = payload[offset:offset + pkt_len]
        pkt_id = pkt_bytes[9]
        config = SENSORS.get(pkt_id)
        if config is None:
            offset += pkt_len
            continue
        sensor_type = config["type"]
        data_section = pkt_bytes[PACKET_HEADER_SIZE:]
        if sensor_type == "EEG" and len(data_section) >= config["data_len"]:
            eeg_data = decode_eeg_data(data_section[:28], config["n_channels"])
            if eeg_data is not None:
                results["EEG"].append(eeg_data)
        offset += pkt_len
    return results


# ---------------------------------------------------------------------------
# EEG Processor: Welch PSD -> frequency band powers + neuroscience metrics
# ---------------------------------------------------------------------------
class EEGProcessor:
    SAMPLE_RATE = 256.0
    BUFFER_SIZE = 512  # 2 seconds of data at 256 Hz

    # Frequency bands (Hz) - narrowed beta to avoid muscle artifact
    BANDS = {
        "delta": (1.0, 4.0),
        "theta": (4.0, 8.0),
        "alpha": (8.0, 13.0),
        "beta":  (13.0, 22.0),
        "gamma": (30.0, 50.0),
    }

    # Channel indices: 0=TP9, 1=AF7, 2=AF8, 3=TP10
    CH_TP9 = 0
    CH_AF7 = 1
    CH_AF8 = 2
    CH_TP10 = 3

    # Artifact thresholds
    AMPLITUDE_THRESHOLD = 300.0  # uV
    AMPLITUDE_REJECT_RATIO = 0.55
    FLATLINE_STD_THRESHOLD = 0.03
    MIN_CLEAN_CHANNELS = 2
    QUALITY_STD_LOW = 0.15
    QUALITY_STD_HIGH = 250.0
    ADAPTIVE_HISTORY = 900
    SCORE_EMA_ALPHA_MIN = 0.05
    SCORE_EMA_ALPHA_MAX = 0.25
    CALIB_MIN_QUALITY = 0.40
    CALIB_MIN_GOOD_SAMPLES = 35

    def __init__(self, n_channels=4):
        self.n_channels = n_channels
        self.buffers = [deque(maxlen=self.BUFFER_SIZE) for _ in range(n_channels)]

        # Calibration state
        self._calibrating = True
        self._calibrated = False
        self._calibration_samples = []  # list of raw metric dicts
        self._calibration_start = None
        self.CALIBRATION_DURATION = CALIBRATION_DURATION
        self._baseline_focus_mean = 0.0
        self._baseline_focus_std = 1.0
        self._baseline_calm_mean = 0.0
        self._baseline_calm_std = 1.0
        self._baseline_alpha = 0.01  # for theta gating
        self._use_zscore = True  # disabled if calibration yields insufficient data
        self._calibration_max_duration = CALIBRATION_MAX_DURATION
        self._last_valid_result = None
        self._focus_history = deque(maxlen=self.ADAPTIVE_HISTORY)
        self._calm_history = deque(maxlen=self.ADAPTIVE_HISTORY)
        self._focus_ema = 0.5
        self._calm_ema = 0.5

        self._bp_sos = None
        self._notch_b = None
        self._notch_a = None
        if HAS_SCIPY:
            try:
                self._bp_sos = butter(
                    4,
                    (1.0, 45.0),
                    btype="bandpass",
                    fs=self.SAMPLE_RATE,
                    output="sos",
                )
                self._notch_b, self._notch_a = iirnotch(60.0, 30.0, fs=self.SAMPLE_RATE)
            except Exception as exc:
                logger.warning("Could not initialize EEG filters: %s", exc)
                self._bp_sos = None
                self._notch_b = None
                self._notch_a = None

    def add_samples(self, eeg_array):
        """Add samples from decoded EEG data. eeg_array shape: (n_samples, n_channels)."""
        for sample in eeg_array:
            for ch in range(min(self.n_channels, len(sample))):
                self.buffers[ch].append(sample[ch])

    def is_ready(self):
        return all(len(b) >= self.BUFFER_SIZE for b in self.buffers)

    def _compute_psd(self, signal):
        """Compute PSD using Welch's method (2s window, 50% overlap, Hamming)."""
        if not HAS_SCIPY:
            # Fallback to simple FFT if scipy not available
            signal = signal - np.mean(signal)
            window = np.hanning(len(signal))
            windowed = signal * window
            spectrum = np.abs(np.fft.rfft(windowed)) ** 2
            freqs = np.fft.rfftfreq(len(signal), 1.0 / self.SAMPLE_RATE)
            return freqs, spectrum

        freqs, psd = scipy_welch(
            signal,
            fs=self.SAMPLE_RATE,
            window='hamming',
            nperseg=self.BUFFER_SIZE,
            noverlap=self.BUFFER_SIZE // 2,
            nfft=self.BUFFER_SIZE,
        )
        return freqs, psd

    def _band_power(self, freqs, psd, low, high):
        """Compute absolute band power by integrating PSD between low and high Hz."""
        mask = (freqs >= low) & (freqs <= high)
        if not np.any(mask):
            return 0.0
        if HAS_SCIPY:
            return float(simpson(psd[mask], x=freqs[mask]))
        else:
            # Fallback: trapezoidal integration
            return float(np.trapz(psd[mask], freqs[mask]))

    def _check_artifact(self, signal):
        """Check if a channel signal contains artifacts.
        Returns True if artifact detected (channel should be rejected)."""
        if not np.all(np.isfinite(signal)):
            return True

        # Amplitude threshold: reject if too many samples exceed threshold
        exceed_ratio = np.mean(np.abs(signal) > self.AMPLITUDE_THRESHOLD)
        if exceed_ratio > self.AMPLITUDE_REJECT_RATIO:
            return True

        # Hard spike detector to catch gross movement/contact pops
        if np.percentile(np.abs(signal), 99) > 1000.0:
            return True

        # Flatline detection: std too low
        if np.std(signal) < self.FLATLINE_STD_THRESHOLD:
            return True
        return False

    def _preprocess_signal(self, signal):
        """Band-pass + notch filtering to improve metric stability."""
        signal = signal - np.mean(signal)
        if not HAS_SCIPY or self._bp_sos is None or len(signal) < 64:
            return signal
        try:
            filtered = sosfiltfilt(self._bp_sos, signal)
            if self._notch_b is not None and self._notch_a is not None:
                filtered = filtfilt(self._notch_b, self._notch_a, filtered)
            return filtered
        except Exception:
            return signal

    def _compute_signal_quality(self, per_channel_raw, artifact_channels):
        """Continuous 0..1 quality score from artifact flags + channel variance."""
        if not per_channel_raw:
            return 0.0

        artifact_set = set(artifact_channels)
        scores = []
        for idx, std_val in enumerate(per_channel_raw):
            score = 1.0
            if idx in artifact_set:
                score *= 0.50

            if std_val < self.QUALITY_STD_LOW:
                score *= max(0.0, std_val / self.QUALITY_STD_LOW)
            elif std_val > self.QUALITY_STD_HIGH:
                score *= max(0.0, self.QUALITY_STD_HIGH / std_val)

            scores.append(max(0.0, min(1.0, score)))

        return float(np.mean(scores))

    def _adaptive_score(self, value, history):
        """Percentile-based adaptive normalization for person/session drift."""
        history.append(float(value))
        if len(history) < 40:
            return None

        arr = np.asarray(history, dtype=np.float64)
        lo = float(np.percentile(arr, 10))
        hi = float(np.percentile(arr, 90))
        span = max(hi - lo, 1e-6)
        return max(0.0, min(1.0, (value - lo) / span))

    def _smooth_scores(self, focus_score, calm_score, signal_quality):
        q = max(0.0, min(1.0, float(signal_quality)))
        alpha = self.SCORE_EMA_ALPHA_MIN + (self.SCORE_EMA_ALPHA_MAX - self.SCORE_EMA_ALPHA_MIN) * q
        self._focus_ema = (1.0 - alpha) * self._focus_ema + alpha * float(focus_score)
        self._calm_ema = (1.0 - alpha) * self._calm_ema + alpha * float(calm_score)
        return self._focus_ema, self._calm_ema

    def _compute_channel_powers(self):
        """Per-channel PSD computation with artifact rejection.
        Returns (band_powers, artifact_channels, per_channel_raw)."""
        band_powers = [{} for _ in range(self.n_channels)]
        per_channel_raw = []
        processed_signals = []
        exceed_ratios = []
        p99_vals = []

        for ch in range(self.n_channels):
            raw_signal = np.array(self.buffers[ch], dtype=np.float64)
            signal = self._preprocess_signal(raw_signal)
            processed_signals.append(signal)
            per_channel_raw.append(float(np.std(signal)))
            exceed_ratios.append(float(np.mean(np.abs(signal) > self.AMPLITUDE_THRESHOLD)))
            p99_vals.append(float(np.percentile(np.abs(signal), 99)))

            freqs, psd = self._compute_psd(signal)
            for name, (lo, hi) in self.BANDS.items():
                band_powers[ch][name] = self._band_power(freqs, psd, lo, hi)

        valid_std = [v for v in per_channel_raw if np.isfinite(v) and v > 0]
        median_std = float(np.median(valid_std)) if valid_std else self.FLATLINE_STD_THRESHOLD
        dynamic_flatline = max(self.FLATLINE_STD_THRESHOLD, 0.08 * median_std)

        artifact_channels = []
        for ch in range(self.n_channels):
            std_val = per_channel_raw[ch]
            exceed_ratio = exceed_ratios[ch]
            p99_val = p99_vals[ch]
            if (
                (not np.isfinite(std_val))
                or (std_val < dynamic_flatline)
                or (exceed_ratio > self.AMPLITUDE_REJECT_RATIO)
                or (p99_val > 1200.0)
            ):
                artifact_channels.append(ch)

        # Avoid pathological all-channel rejection by keeping the best channels.
        if len(artifact_channels) == self.n_channels and self.n_channels > 1:
            ranked = sorted(
                range(self.n_channels),
                key=lambda ch: (
                    exceed_ratios[ch],
                    p99_vals[ch],
                    abs(per_channel_raw[ch] - median_std),
                ),
            )
            keep = set(ranked[: max(1, self.n_channels // 2)])
            artifact_channels = [ch for ch in range(self.n_channels) if ch not in keep]

        return band_powers, artifact_channels, per_channel_raw

    def _average_clean_bands(self, band_powers, clean_channels):
        """Average band powers across clean channels and compute relative values.
        Returns (avg_bands_relative, bp_func) where bp_func safely gets per-channel power."""
        epsilon = 1e-10
        artifact_set = set(range(self.n_channels)) - set(clean_channels)

        avg_bands = {}
        for name in self.BANDS:
            clean_vals = [band_powers[ch][name] for ch in clean_channels]
            total = sum(clean_vals)
            avg_bands[name] = float(np.mean(clean_vals)) if total > 0 else 0.0

        total_avg = sum(avg_bands.values())
        if total_avg > epsilon:
            avg_bands_relative = {name: val / total_avg for name, val in avg_bands.items()}
        else:
            avg_bands_relative = {name: 0.0 for name in self.BANDS}

        def bp(ch, band):
            return 0.0 if ch in artifact_set else band_powers[ch][band]

        return avg_bands_relative, bp

    def _compute_focus_metric(self, bp, clean_channels):
        """Pope et al. engagement index: beta / (alpha + theta).
        Frontal weighted 60%, temporal 40%. Returns focus_log."""
        epsilon = 1e-10
        frontal_chs = [self.CH_AF7, self.CH_AF8]
        temporal_chs = [self.CH_TP9, self.CH_TP10]
        clean_frontal = [ch for ch in frontal_chs if ch in clean_channels]
        clean_temporal = [ch for ch in temporal_chs if ch in clean_channels]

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

        if clean_frontal and clean_temporal:
            raw_engagement = 0.6 * frontal_engagement + 0.4 * temporal_engagement
        elif clean_frontal:
            raw_engagement = frontal_engagement
        elif clean_temporal:
            raw_engagement = temporal_engagement
        else:
            raw_engagement = epsilon

        return float(np.log10(max(raw_engagement, epsilon)))

    def _compute_calm_metric(self, bp, clean_channels):
        """Composite relaxation: 50% alpha/beta ratio, 20% FAA, 30% theta gated by alpha.
        Returns (calm_composite, frontal_alpha_avg)."""
        epsilon = 1e-10
        frontal_chs = [self.CH_AF7, self.CH_AF8]
        temporal_chs = [self.CH_TP9, self.CH_TP10]
        clean_frontal = [ch for ch in frontal_chs if ch in clean_channels]
        clean_temporal = [ch for ch in temporal_chs if ch in clean_channels]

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
            raw_relax = 0.6 * temporal_relax + 0.4 * frontal_relax
        elif clean_temporal:
            raw_relax = temporal_relax
        elif clean_frontal:
            raw_relax = frontal_relax
        else:
            raw_relax = 1.0

        relax_log = np.log10(max(raw_relax, epsilon))

        # Frontal alpha asymmetry (FAA)
        if self.CH_AF8 in clean_channels and self.CH_AF7 in clean_channels:
            faa = np.log(max(bp(self.CH_AF8, "alpha"), epsilon)) - np.log(max(bp(self.CH_AF7, "alpha"), epsilon))
            faa_norm = 1.0 / (1.0 + np.exp(-faa))
        else:
            faa_norm = 0.5

        # Theta gated by alpha (meditation depth)
        frontal_alpha_avg = 0.0
        if clean_frontal:
            frontal_theta_avg = np.mean([bp(ch, "theta") for ch in clean_frontal])
            frontal_alpha_avg = np.mean([bp(ch, "alpha") for ch in clean_frontal])
            if self._calibrated:
                alpha_gate = min(frontal_alpha_avg / max(self._baseline_alpha, epsilon), 1.0)
            else:
                alpha_gate = 0.5
            theta_gated = frontal_theta_avg * alpha_gate
        else:
            theta_gated = epsilon

        calm_composite = (0.50 * relax_log
                          + 0.20 * faa_norm
                          + 0.30 * np.log10(max(theta_gated, epsilon)))

        return calm_composite, frontal_alpha_avg

    def _update_calibration(self, focus_log, calm_composite, frontal_alpha_avg, signal_quality, n_clean):
        """Calibration state machine. Returns progress (0.0-1.0)."""
        now = time.time()

        if not self._calibrating:
            return 1.0

        if self._calibration_start is None:
            self._calibration_start = now

        elapsed_cal = now - self._calibration_start
        progress = min(elapsed_cal / self.CALIBRATION_DURATION, 1.0)
        sample_is_good = (
            np.isfinite(focus_log)
            and np.isfinite(calm_composite)
            and signal_quality >= self.CALIB_MIN_QUALITY
            and n_clean >= 2
        )
        if sample_is_good:
            self._calibration_samples.append({
                "focus_log": focus_log,
                "calm_composite": calm_composite,
                "frontal_alpha_avg": frontal_alpha_avg,
            })

        if elapsed_cal >= self.CALIBRATION_DURATION:
            n_samples = len(self._calibration_samples)
            if n_samples < self.CALIB_MIN_GOOD_SAMPLES and elapsed_cal < self._calibration_max_duration:
                self.CALIBRATION_DURATION = min(
                    self.CALIBRATION_DURATION + 5.0,
                    self._calibration_max_duration)
                progress = min(elapsed_cal / self.CALIBRATION_DURATION, 1.0)
            else:
                focus_vals = [s["focus_log"] for s in self._calibration_samples]
                calm_vals = [s["calm_composite"] for s in self._calibration_samples]
                alpha_vals = [s["frontal_alpha_avg"] for s in self._calibration_samples if s["frontal_alpha_avg"] > 0]

                if focus_vals:
                    f_arr = np.asarray(focus_vals, dtype=np.float64)
                    f_med = float(np.median(f_arr))
                    f_mad = float(np.median(np.abs(f_arr - f_med)))
                    self._baseline_focus_mean = f_med
                    self._baseline_focus_std = max(1.4826 * f_mad, 0.1)
                if calm_vals:
                    c_arr = np.asarray(calm_vals, dtype=np.float64)
                    c_med = float(np.median(c_arr))
                    c_mad = float(np.median(np.abs(c_arr - c_med)))
                    self._baseline_calm_mean = c_med
                    self._baseline_calm_std = max(1.4826 * c_mad, 0.1)
                if alpha_vals:
                    self._baseline_alpha = float(np.median(np.asarray(alpha_vals, dtype=np.float64)))

                if n_samples < 12:
                    self._use_zscore = False

                self._calibrated = True
                self._calibrating = False
                progress = 1.0
                logger.info("Calibration complete (good_n=%d, zscore=%s): "
                            "focus_mean=%.3f, focus_std=%.3f, calm_mean=%.3f, calm_std=%.3f",
                            n_samples, self._use_zscore,
                            self._baseline_focus_mean, self._baseline_focus_std,
                            self._baseline_calm_mean, self._baseline_calm_std)

        return progress

    def _normalize_scores(self, focus_log, calm_composite):
        """Z-score or fixed-range normalization depending on calibration state.
        Returns (focus_score, calm_score)."""
        if self._calibrating:
            focus_score = max(0.0, min(1.0, (focus_log + 2.0) / 2.5))
            calm_score = max(0.0, min(1.0, (calm_composite + 1.5) / 4.0))
        elif self._use_zscore:
            focus_z = (focus_log - self._baseline_focus_mean) / self._baseline_focus_std
            focus_score = max(0.0, min(1.0, focus_z * 0.25 + 0.5))
            calm_z = (calm_composite - self._baseline_calm_mean) / self._baseline_calm_std
            calm_score = max(0.0, min(1.0, calm_z * 0.25 + 0.5))
        else:
            focus_score = max(0.0, min(1.0, (focus_log + 2.0) / 2.5))
            calm_score = max(0.0, min(1.0, (calm_composite + 1.5) / 4.0))
        return focus_score, calm_score

    def compute_bands(self):
        """Compute per-channel band powers using Welch PSD, with artifact rejection
        and neuroscience-backed focus/calm metrics."""
        if not self.is_ready():
            # Emit a lightweight pre-roll frame so the frontend can render
            # immediately while the PSD buffer is filling.
            if self._calibration_start is None:
                self._calibration_start = time.time()

            min_fill = min((len(b) for b in self.buffers), default=0)
            fill_ratio = max(0.0, min(1.0, min_fill / float(self.BUFFER_SIZE)))
            cal_progress = min(
                (time.time() - self._calibration_start) / self.CALIBRATION_DURATION,
                1.0,
            )

            per_channel_raw = []
            for b in self.buffers:
                if len(b) >= 2:
                    per_channel_raw.append(float(np.std(np.asarray(b, dtype=np.float32))))
                elif len(b) == 1:
                    per_channel_raw.append(float(abs(b[-1])))
                else:
                    per_channel_raw.append(0.0)

            # Small non-zero baselines keep the shader visible during startup.
            base = 0.04 + 0.16 * fill_ratio
            return {
                "bands": {
                    "delta": round(base * 1.10, 4),
                    "theta": round(base * 0.95, 4),
                    "alpha": round(base * 1.20, 4),
                    "beta": round(base * 0.85, 4),
                    "gamma": round(base * 0.55, 4),
                },
                "raw": per_channel_raw,
                "focus": round(0.12 + 0.30 * fill_ratio, 4),
                "calm": round(0.30 + 0.35 * (1.0 - fill_ratio), 4),
                "calibrating": True,
                "calibration_progress": round(max(cal_progress, fill_ratio), 4),
                "artifact_channels": [],
                "signal_quality": round(fill_ratio, 4),
            }

        band_powers, artifact_channels, per_channel_raw = self._compute_channel_powers()

        clean_channels = [ch for ch in range(self.n_channels) if ch not in artifact_channels]
        n_clean = len(clean_channels)
        signal_quality = self._compute_signal_quality(per_channel_raw, artifact_channels)

        # Require at least MIN_CLEAN_CHANNELS to compute metrics
        if n_clean < self.MIN_CLEAN_CHANNELS:
            cal_progress = 0.0
            if self._calibrating:
                now = time.time()
                if self._calibration_start is None:
                    self._calibration_start = now
                cal_progress = min((now - self._calibration_start) / self.CALIBRATION_DURATION, 1.0)
            elif self._calibrated:
                cal_progress = 1.0

            # Best-effort fallback: derive relative bands from all channels,
            # even when artifact gating rejects all "clean" channels.
            epsilon = 1e-10
            avg_all = {}
            for name in self.BANDS:
                vals = [band_powers[ch][name] for ch in range(self.n_channels)]
                avg_all[name] = float(np.mean(vals)) if vals else 0.0
            total_all = sum(avg_all.values())
            if total_all > epsilon:
                rel_all = {name: round(val / total_all, 4) for name, val in avg_all.items()}
            else:
                # If PSD is truly near-zero, keep a tiny stable baseline.
                rel_all = {"delta": 0.24, "theta": 0.20, "alpha": 0.26, "beta": 0.19, "gamma": 0.11}

            if self._last_valid_result is not None:
                # Hold last valid spectrum with slight damping during noisy windows.
                held_bands = {
                    name: round(max(0.0, val * 0.985), 4)
                    for name, val in self._last_valid_result["bands"].items()
                }
                held_focus = round(max(0.0, min(1.0, self._last_valid_result["focus"] * 0.99)), 4)
                held_calm = round(max(0.0, min(1.0, self._last_valid_result["calm"] * 0.995)), 4)
                return {
                    # Blend held spectrum with current all-channel estimate so
                    # visuals remain responsive instead of freezing.
                    "bands": {
                        name: round(0.7 * held_bands[name] + 0.3 * rel_all[name], 4)
                        for name in self.BANDS
                    },
                    "raw": per_channel_raw,
                    "focus": held_focus,
                    "calm": held_calm,
                    "calibrating": self._calibrating,
                    "calibration_progress": round(cal_progress, 4),
                    "artifact_channels": artifact_channels,
                    "signal_quality": round(signal_quality, 4),
                }

            return {
                "bands": rel_all,
                "raw": per_channel_raw,
                "focus": 0.2,
                "calm": 0.55,
                "calibrating": self._calibrating,
                "calibration_progress": round(cal_progress, 4),
                "artifact_channels": artifact_channels,
                "signal_quality": round(signal_quality, 4),
            }

        avg_bands_relative, bp = self._average_clean_bands(band_powers, clean_channels)
        focus_log = self._compute_focus_metric(bp, clean_channels)
        calm_composite, frontal_alpha_avg = self._compute_calm_metric(bp, clean_channels)
        progress = self._update_calibration(
            focus_log,
            calm_composite,
            frontal_alpha_avg,
            signal_quality,
            n_clean,
        )
        focus_score, calm_score = self._normalize_scores(focus_log, calm_composite)

        focus_adapt = self._adaptive_score(focus_log, self._focus_history)
        calm_adapt = self._adaptive_score(calm_composite, self._calm_history)
        if focus_adapt is not None:
            focus_score = 0.60 * focus_score + 0.40 * focus_adapt
        if calm_adapt is not None:
            calm_score = 0.60 * calm_score + 0.40 * calm_adapt

        focus_score, calm_score = self._smooth_scores(focus_score, calm_score, signal_quality)

        result = {
            "bands": avg_bands_relative,
            "raw": per_channel_raw,
            "focus": round(focus_score, 4),
            "calm": round(calm_score, 4),
            "calibrating": self._calibrating,
            "calibration_progress": round(progress, 4),
            "artifact_channels": artifact_channels,
            "signal_quality": round(signal_quality, 4),
        }
        self._last_valid_result = {
            "bands": dict(result["bands"]),
            "focus": result["focus"],
            "calm": result["calm"],
        }
        return result


# ---------------------------------------------------------------------------
# Athena Visualizer Connector
#
# Thread-safety: All async methods run on the same event loop thread. BLE
# notification callbacks (handle_data, handle_control) are invoked by bleak
# from the same asyncio thread via call_soon_threadsafe, so shared state
# (buffers, counters, latest_data) is accessed serially — no locks needed
# under CPython's GIL + single event loop. If this code were adapted to
# use multiple threads or a multi-threaded executor, the EEGProcessor
# buffers and ws_clients set would need synchronization.
# ---------------------------------------------------------------------------
class AthenaVisualizerConnector:
    def __init__(self, ws_port=WS_PORT, osc_ip=OSC_IP, osc_port=OSC_PORT, enable_osc=True):
        self.ws_port = ws_port
        self.enable_osc = enable_osc and HAS_OSC

        if self.enable_osc:
            self.osc = udp_client.SimpleUDPClient(osc_ip, osc_port)
        else:
            self.osc = None

        self.processor = EEGProcessor(n_channels=4)
        self.streaming = False
        self.packet_count = 0
        self.eeg_sample_count = 0
        self.last_status_time = 0
        self.start_time = None

        # WebSocket state
        self.ws_clients = set()
        self.latest_data = None
        self.last_broadcast_time = 0
        self.broadcast_interval = 1.0 / BROADCAST_FPS
        self._data_mode = "live"  # "live" or "demo"

        # Processing queue: handle_data puts signals, _processing_loop consumes
        self._process_queue = asyncio.Queue(maxsize=256)

        # Shutdown event for graceful termination
        self._shutdown = asyncio.Event()

    # -- BLE callbacks -------------------------------------------------------

    def handle_control(self, sender, data):
        try:
            text = data[1:].decode('utf-8', errors='ignore').rstrip('\x00')
            if text.strip() and '"rc"' not in text:
                logger.debug("Device: %s", text[:60])
        except Exception:
            pass

    def handle_data(self, sender, data):
        """BLE notification callback — parse + buffer only, no heavy computation."""
        self.packet_count += 1

        if not self.streaming:
            self.streaming = True
            self.start_time = time.time()
            logger.info("STREAMING STARTED!")

        parsed = parse_packet(data)

        for eeg_array in parsed["EEG"]:
            self.processor.add_samples(eeg_array)

            if self.osc:
                for sample in eeg_array:
                    if len(sample) >= 4:
                        self.osc.send_message("/muse/eeg", sample[:4].tolist())

            self.eeg_sample_count += eeg_array.shape[0] * eeg_array.shape[1] // 4

        # Signal the processing loop that new data is available
        try:
            self._process_queue.put_nowait(True)
        except asyncio.QueueFull:
            pass  # processing loop will catch up

    async def _processing_loop(self):
        """Async task that consumes the queue and runs compute_bands() throttled at ~30fps."""
        while True:
            await self._process_queue.get()
            # Drain any additional queued signals to avoid buildup
            while not self._process_queue.empty():
                try:
                    self._process_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break

            now = time.time()
            if now - self.last_broadcast_time >= self.broadcast_interval:
                self.last_broadcast_time = now
                result = self.processor.compute_bands()
                if result is not None:
                    self.latest_data = result

            # Status update every 5 seconds
            if now - self.last_status_time > STATUS_LOG_INTERVAL:
                self.last_status_time = now
                elapsed = now - self.start_time if self.start_time else 0
                rate = self.eeg_sample_count / elapsed if elapsed > 0 else 0
                clients = len(self.ws_clients)
                if self.latest_data:
                    sq = float(self.latest_data.get("signal_quality", 0.0))
                    ac = len(self.latest_data.get("artifact_channels", []))
                    clean = max(0, self.processor.n_channels - ac)
                    cal = bool(self.latest_data.get("calibrating", False))
                    good_n = len(self.processor._calibration_samples)
                    logger.info(
                        "Packets: %5d | EEG: %6d | %.0f Hz | WS: %d | SQ: %.2f | Clean: %d | Art: %d | Cal: %s | CalN: %d",
                        self.packet_count, self.eeg_sample_count, rate, clients, sq, clean, ac, cal, good_n
                    )
                else:
                    logger.info("Packets: %5d | EEG: %6d | %.0f Hz | WS clients: %d",
                                self.packet_count, self.eeg_sample_count, rate, clients)

    # -- WebSocket server ----------------------------------------------------

    async def _send_to_clients(self, msg_dict):
        """Send a JSON message to all connected WebSocket clients."""
        if not self.ws_clients:
            return
        msg = json.dumps(msg_dict)
        dead = set()
        for ws in self.ws_clients.copy():
            try:
                await ws.send(msg)
            except Exception:
                dead.add(ws)
        self.ws_clients -= dead

    async def broadcast_state(self, state, **kwargs):
        """Broadcast a connection status message to all WS clients."""
        msg = {"type": "status", "state": state}
        msg.update(kwargs)
        await self._send_to_clients(msg)

    async def ws_handler(self, websocket):
        self.ws_clients.add(websocket)
        remote = websocket.remote_address
        logger.info("WebSocket client connected: %s", remote)
        # Send current state to newly connected client so it doesn't miss lifecycle events
        try:
            if self.streaming or self._data_mode == "demo":
                if self.processor._calibrating:
                    progress = 0.0
                    if self.processor._calibration_start is not None:
                        progress = min((time.time() - self.processor._calibration_start)
                                       / self.processor.CALIBRATION_DURATION, 1.0)
                    await websocket.send(json.dumps({
                        "type": "status", "state": "calibrating",
                        "calibration_progress": round(progress, 2)
                    }))
                else:
                    await websocket.send(json.dumps({"type": "status", "state": "streaming"}))
                if self._data_mode == "demo":
                    await websocket.send(json.dumps({"type": "status", "state": "demo"}))
        except Exception:
            pass
        try:
            async for message in websocket:
                pass  # We don't expect messages from the client
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            self.ws_clients.discard(websocket)
            logger.info("WebSocket client disconnected: %s", remote)

    async def ws_broadcast_loop(self):
        """Broadcast latest brain data to all connected WebSocket clients at ~30fps."""
        last_cal_broadcast = 0.0
        was_calibrating = True
        while not self._shutdown.is_set():
            if self.latest_data and self.ws_clients:
                msg = {"type": "eeg", **self.latest_data, "mode": self._data_mode}
                await self._send_to_clients(msg)
            # Broadcast calibration status every ~0.5s so intro overlay updates
            now = time.time()
            if self.processor._calibrating and now - last_cal_broadcast >= 0.5:
                last_cal_broadcast = now
                progress = 0.0
                if self.processor._calibration_start is not None:
                    progress = min((now - self.processor._calibration_start)
                                   / self.processor.CALIBRATION_DURATION, 1.0)
                await self.broadcast_state("calibrating", calibration_progress=round(progress, 2))
            # Send "streaming" once when calibration finishes so intro fades out
            if was_calibrating and not self.processor._calibrating:
                await self.broadcast_state("streaming")
            was_calibrating = self.processor._calibrating
            await asyncio.sleep(self.broadcast_interval)

    # -- BLE connection helpers -----------------------------------------------

    async def _scan_for_muse(self, timeout=BLE_SCAN_TIMEOUT, interval=BLE_SCAN_INTERVAL):
        """Scan for Muse S device, broadcasting progress to WS clients."""
        logger.info("Scanning for Muse S Athena...")
        elapsed_scan = 0.0

        while elapsed_scan < timeout:
            progress = elapsed_scan / timeout
            await self.broadcast_state("scanning", progress=round(progress, 2))
            logger.info("Scanning... %d%%", int(progress * 100))

            devices = await BleakScanner.discover(timeout=interval)
            muse = next((d for d in devices if d.name and "MuseS" in d.name), None)
            if muse:
                return muse
            elapsed_scan += interval

        await self.broadcast_state("scanning", progress=1.0)
        return None

    async def _initialize_muse(self, client):
        """Send halt/version/preset/stream commands to initialize the Muse."""
        await client.start_notify(CHAR_CONTROL, self.handle_control)
        await client.start_notify(CHAR_DATA_1, self.handle_data)
        await client.start_notify(CHAR_DATA_3, self.handle_data)
        logger.info("Subscribed to data channels")

        logger.info("Initializing...")
        await self.broadcast_state("initializing")

        await client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)
        await asyncio.sleep(0.3)

        await client.write_gatt_char(CHAR_CONTROL, make_cmd("v1\n"), response=False)
        await asyncio.sleep(0.5)

        logger.info("Setting preset p1035 (full sensors)...")
        await client.write_gatt_char(CHAR_CONTROL, make_cmd("p1035\n"), response=False)
        await asyncio.sleep(0.5)

        logger.info("Starting stream (dc001 x2)...")
        await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
        await asyncio.sleep(0.3)
        await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
        await asyncio.sleep(1.0)

        if not self.streaming:
            logger.info("Trying direct start...")
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
            await asyncio.sleep(1.0)

    async def _stream_loop(self, client, duration):
        """Keep-alive loop with error handling. Returns False if BLE error requires reconnect."""
        if not self.streaming:
            logger.warning("No data received. Headband may need to be worn.")
            return True  # no point reconnecting if headband isn't worn

        logger.info("=" * 50)
        logger.info("STREAMING TO VISUALIZER! Open browser to see your brain waves")
        logger.info("=" * 50)
        self._data_mode = "live"
        await self.broadcast_state("streaming")

        start = time.time()
        while time.time() - start < duration and not self._shutdown.is_set():
            try:
                await client.write_gatt_char(CHAR_CONTROL, CMD_KEEP_ALIVE, response=False)
            except BleakError as e:
                logger.warning("BLE keep-alive error: %s", e)
                await self.broadcast_state("reconnecting")
                return False  # signal reconnection needed
            await asyncio.sleep(BLE_KEEPALIVE_INTERVAL)

        try:
            await client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)
        except BleakError:
            pass

        elapsed = time.time() - self.start_time if self.start_time else 0
        logger.info("Stream complete! Duration: %.1fs | Packets: %d | EEG: %d",
                    elapsed, self.packet_count, self.eeg_sample_count)
        return True  # completed normally

    # -- Main BLE connection -------------------------------------------------

    async def connect_and_stream(self, duration=600):
        """Connect to Athena, start WebSocket server, and stream.
        WS server and broadcast loop persist; BLE connection retries on failure."""
        logger.info("=" * 50)
        logger.info("Muse S Athena -> Brain Wave Visualizer")
        logger.info("WebSocket: ws://localhost:%d", self.ws_port)
        if self.enable_osc:
            logger.info("OSC: 127.0.0.1:7000 (MuseLab)")
        logger.info("Duration: %d seconds", duration)
        logger.info("=" * 50)

        # Start WebSocket server (persists across BLE reconnections)
        ws_server = await ws_serve(self.ws_handler, "localhost", self.ws_port)
        logger.info("WebSocket server listening on port %d", self.ws_port)

        # Start broadcast loop and processing loop (persist across BLE reconnections)
        broadcast_task = asyncio.create_task(self.ws_broadcast_loop())
        processing_task = asyncio.create_task(self._processing_loop())

        # Open visualizer in browser
        html_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "visualizer.html")
        if os.path.exists(html_path):
            file_url = f"file://{html_path}"
            logger.info("Opening visualizer: %s", file_url)
            webbrowser.open(file_url)
        else:
            logger.warning("visualizer.html not found at %s", html_path)

        # Initial scan
        muse = await self._scan_for_muse()

        if not muse:
            logger.warning("Muse not found. Make sure headband is powered on and not connected to phone app.")
            logger.info("Running in DEMO MODE (synthetic data)...")
            self._data_mode = "demo"
            await self.broadcast_state("demo")
            await self._demo_mode(duration)
            processing_task.cancel()
            broadcast_task.cancel()
            ws_server.close()
            return False

        # BLE retry loop with exponential backoff
        retry_delay = BLE_RETRY_INITIAL
        max_retry_delay = BLE_RETRY_MAX
        remaining = duration

        while remaining > 0 and not self._shutdown.is_set():
            logger.info("Found: %s", muse.name)
            await self.broadcast_state("found", device=muse.name)
            await asyncio.sleep(0.8)

            await self.broadcast_state("connecting")
            try:
                async with BleakClient(muse.address, timeout=BLE_CONNECT_TIMEOUT) as client:
                    logger.info("Connected")
                    self.streaming = False
                    stream_start = time.time()

                    await self._initialize_muse(client)
                    completed = await self._stream_loop(client, remaining)

                    elapsed = time.time() - stream_start
                    remaining -= elapsed

                    if completed:
                        break  # normal completion or no data

                    # Reset retry delay on successful connection
                    retry_delay = BLE_RETRY_INITIAL

            except (BleakError, OSError) as e:
                logger.warning("BLE connection error: %s", e)

            if remaining <= 0:
                break

            # Reconnection with exponential backoff
            logger.info("Reconnecting in %.0fs...", retry_delay)
            await self.broadcast_state("reconnecting", retry_in=retry_delay)
            await asyncio.sleep(retry_delay)
            retry_delay = min(retry_delay * 2, max_retry_delay)

            # Re-scan for device
            muse = await self._scan_for_muse(timeout=10.0)
            if not muse:
                logger.warning("Device not found during re-scan. Retrying...")
                continue

        await self.broadcast_state("shutdown")
        processing_task.cancel()
        broadcast_task.cancel()
        ws_server.close()
        return self.streaming

    async def _demo_mode(self, duration=600):
        """Generate synthetic brain data for testing without headset.
        Uses slow sinusoidal modulation to simulate changing focus/calm states."""
        logger.info("Generating synthetic brain waves...")
        t = 0.0
        dt = 1.0 / 256.0
        start = time.time()

        # Send neutral placeholder so the client gets data before the 2s buffer fills
        self.latest_data = {
            "bands": {name: 0.0 for name in EEGProcessor.BANDS},
            "raw": [0, 0, 0, 0],
            "focus": 0.0, "calm": 0.0,
            "calibrating": True, "calibration_progress": 0.0,
            "artifact_channels": [], "signal_quality": 1.0,
        }

        while time.time() - start < duration and not self._shutdown.is_set():
            elapsed = time.time() - start

            # Slow sinusoidal modulation of amplitude ratios (period ~30-60s)
            # These create time-varying focus and calm states
            focus_mod = 0.5 + 0.5 * np.sin(2 * np.pi * elapsed / 45.0)   # 45s period
            calm_mod = 0.5 + 0.5 * np.sin(2 * np.pi * elapsed / 60.0 + 1.0)  # 60s period, phase offset

            # Scale band amplitudes based on modulation
            # Higher focus_mod -> more beta, less alpha/theta
            # Higher calm_mod -> more alpha, less beta
            beta_amp = 2.0 + 6.0 * focus_mod * (1.0 - 0.5 * calm_mod)
            alpha_amp = 5.0 + 10.0 * calm_mod * (1.0 - 0.3 * focus_mod)
            theta_amp = 3.0 + 5.0 * calm_mod * 0.7
            delta_amp = 6.0 + 3.0 * (1.0 - focus_mod)
            gamma_amp = 0.5 + 1.5 * focus_mod

            # Generate 4 samples of synthetic EEG
            samples = np.zeros((4, 4), dtype=np.float32)
            for i in range(4):
                tt = t + i * dt
                for ch in range(4):
                    # Per-channel phase offset for spatial diversity
                    phase = ch * 0.5
                    # Slight per-channel amplitude variation
                    ch_scale = 1.0 + 0.1 * np.sin(ch * 1.3 + elapsed * 0.1)
                    samples[i, ch] = ch_scale * (
                        delta_amp * np.sin(2 * np.pi * 2.0 * tt + phase) +
                        theta_amp * np.sin(2 * np.pi * 6.0 * tt + phase) +
                        alpha_amp * np.sin(2 * np.pi * 10.0 * tt + phase) +
                        beta_amp * np.sin(2 * np.pi * 18.0 * tt + phase) +
                        gamma_amp * np.sin(2 * np.pi * 40.0 * tt + phase) +
                        np.random.randn() * 1.5
                    )
            t += 4 * dt

            self.processor.add_samples(samples)

            if self.processor.is_ready():
                result = self.processor.compute_bands()
                if result is not None:
                    self.latest_data = result

            # ~256 samples/sec = sleep ~15.6ms per 4-sample batch
            await asyncio.sleep(dt * 4)


async def main():
    connector = AthenaVisualizerConnector()

    # Install signal handlers for graceful shutdown
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, connector._shutdown.set)

    await connector.connect_and_stream(duration=STREAM_DURATION)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="  %(levelname)s  %(message)s",
    )
    logger.info("Starting Muse S Athena -> Brain Wave Visualizer...")
    logger.info("Press Ctrl+C to stop")

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Stopped by user")
