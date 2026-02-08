"""CustomBLEBackend: reverse-engineered Muse S Athena BLE protocol via bleak."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import AsyncIterator

import numpy as np

from config import HardwareConfig
from .base import HardwareBackend, EEGChunk

logger = logging.getLogger(__name__)

try:
    from bleak import BleakClient, BleakScanner, BleakError
    HAS_BLEAK = True
except ImportError:
    HAS_BLEAK = False

# ---------------------------------------------------------------------------
# BLE Protocol Constants
# ---------------------------------------------------------------------------
CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"

CMD_HALT = bytes([0x02, 0x68, 0x0A])
CMD_KEEP_ALIVE = bytes([0x02, 0x6B, 0x0A])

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
# Bit-level unpacking
# ---------------------------------------------------------------------------
def _bytes_to_bits(data_bytes: bytes, n_bytes: int) -> list[int]:
    bits: list[int] = []
    for byte in data_bytes[:n_bytes]:
        for bit_pos in range(8):
            bits.append((byte >> bit_pos) & 1)
    return bits


def _extract_packed_int(bits: list[int], bit_start: int, bit_width: int) -> int:
    value = 0
    for bit_idx in range(bit_width):
        if bits[bit_start + bit_idx]:
            value |= 1 << bit_idx
    return value


def _decode_eeg_data(data_bytes: bytes, n_channels: int) -> np.ndarray | None:
    if len(data_bytes) < 28:
        return None
    n_samples = 4 if n_channels == 4 else 2
    bits = _bytes_to_bits(data_bytes, 28)
    data = np.zeros((n_samples, n_channels), dtype=np.float32)
    for sample_idx in range(n_samples):
        for channel_idx in range(n_channels):
            bit_start = (sample_idx * n_channels + channel_idx) * 14
            int_value = _extract_packed_int(bits, bit_start, 14)
            if int_value >= 8192:
                int_value -= 16384
            data[sample_idx, channel_idx] = int_value * EEG_SCALE
    return data


def _parse_packet(payload: bytes) -> list[np.ndarray]:
    """Extract EEG arrays from a raw BLE notification payload."""
    eeg_packets: list[np.ndarray] = []
    offset = 0
    while offset + PACKET_HEADER_SIZE <= len(payload):
        pkt_len = payload[offset]
        if pkt_len == 0:
            offset += 1
            continue
        if pkt_len < PACKET_HEADER_SIZE or offset + pkt_len > len(payload):
            break
        pkt = payload[offset:offset + pkt_len]
        pkt_id = pkt[9]
        config = SENSORS.get(pkt_id)
        if config and config["type"] == "EEG":
            data_section = pkt[PACKET_HEADER_SIZE:]
            if len(data_section) >= config["data_len"]:
                decoded = _decode_eeg_data(data_section[:28], config["n_channels"])
                if decoded is not None:
                    eeg_packets.append(decoded)
        offset += pkt_len
    return eeg_packets


def _make_cmd(text: str) -> bytes:
    encoded = text.encode("utf-8")
    return bytes([len(encoded)]) + encoded


# ---------------------------------------------------------------------------
# Backend
# ---------------------------------------------------------------------------
class CustomBLEBackend(HardwareBackend):
    """Wraps the existing reverse-engineered Muse S Athena BLE protocol."""

    def __init__(self, config: HardwareConfig) -> None:
        if not HAS_BLEAK:
            raise ImportError("bleak is not installed: pip install bleak")
        self._config = config
        self._client: BleakClient | None = None
        self._address: str | None = None
        self._queue: asyncio.Queue[np.ndarray] | None = None
        self._streaming = False

    async def configure(self) -> None:
        # Create loop-bound Queue inside the running event loop (Python 3.9 compat)
        self._queue = asyncio.Queue(maxsize=1024)
        logger.info("CustomBLE backend configured")

    async def connect(self) -> None:
        """Scan for Muse S and establish BLE connection."""
        cfg = self._config

        # Scan
        logger.info("Scanning for Muse S Athena (timeout %.0fs)...", cfg.scan_timeout)
        elapsed = 0.0
        muse = None
        while elapsed < cfg.scan_timeout:
            devices = await BleakScanner.discover(timeout=cfg.scan_interval)
            muse = next(
                (d for d in devices if d.name and cfg.device_name_filter.lower() in d.name.lower()),
                None,
            )
            if muse:
                break
            elapsed += cfg.scan_interval

        if not muse:
            raise ConnectionError("Muse S not found. Ensure headband is powered on.")

        logger.info("Found: %s (%s)", muse.name, muse.address)
        self._address = muse.address

        self._client = BleakClient(muse.address, timeout=cfg.connect_timeout)
        await self._client.connect()
        logger.info("BLE connected")

        # Initialize: subscribe + command sequence
        await self._client.start_notify(CHAR_CONTROL, self._handle_control)
        await self._client.start_notify(CHAR_DATA_1, self._handle_data)
        await self._client.start_notify(CHAR_DATA_3, self._handle_data)

        await self._client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)
        await asyncio.sleep(0.3)
        await self._client.write_gatt_char(CHAR_CONTROL, _make_cmd("v1\n"), response=False)
        await asyncio.sleep(0.5)

        # Robust fallback preset sequence from athena_muselab.py
        started = await self._attempt_start("p1035")
        if not started:
            logger.warning("No stream after p1035, trying direct start...")
            started = await self._attempt_start(None)
        if not started:
            logger.warning("No stream after direct start, trying p1041...")
            started = await self._attempt_start("p1041")
        if not started:
            raise ConnectionError("No EEG stream detected. Wear the headband and retry.")

        logger.info("Muse S streaming started")

    async def disconnect(self) -> None:
        if self._client and self._client.is_connected:
            try:
                await self._client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)
                await self._client.disconnect()
            except Exception as exc:
                logger.warning("BLE disconnect error: %s", exc)
        self._client = None
        self._streaming = False
        logger.info("BLE disconnected")

    async def stream(self) -> AsyncIterator[EEGChunk]:
        """Yield EEGChunks from BLE notification queue."""
        if self._client is None or not self._client.is_connected:
            raise RuntimeError("connect() must be called before stream()")

        keepalive_interval = self._config.keepalive_interval
        last_keepalive = time.time()

        while self._client and self._client.is_connected:
            # Send keep-alive periodically
            now = time.time()
            if now - last_keepalive >= keepalive_interval:
                try:
                    await self._client.write_gatt_char(CHAR_CONTROL, CMD_KEEP_ALIVE, response=False)
                except Exception as exc:
                    logger.warning("Keep-alive failed: %s", exc)
                    break
                last_keepalive = now

            # Drain queue
            try:
                eeg_array = await asyncio.wait_for(self._queue.get(), timeout=0.1)
                yield EEGChunk(
                    samples=eeg_array.astype(np.float64),
                    timestamp=time.time(),
                    sample_rate=256.0,
                    channel_names=list(self._config.channel_map.names),
                )
            except asyncio.TimeoutError:
                continue

    # -- Internal callbacks --------------------------------------------------

    def _handle_control(self, sender, data: bytearray) -> None:
        try:
            text = bytes(data[1:]).decode("utf-8", errors="ignore").rstrip("\x00")
            if text.strip() and '"rc"' not in text:
                logger.debug("Device: %s", text[:60])
        except Exception:
            pass

    def _handle_data(self, sender, data: bytearray) -> None:
        if not self._streaming:
            self._streaming = True
            logger.info("BLE streaming started")

        eeg_packets = _parse_packet(bytes(data))
        for eeg_array in eeg_packets:
            try:
                self._queue.put_nowait(eeg_array)
            except asyncio.QueueFull:
                pass  # drop oldest to keep real-time

    async def _attempt_start(self, preset: str | None) -> bool:
        """Try to start streaming, optionally with a preset command."""
        if self._streaming:
            return True

        if preset:
            await self._client.write_gatt_char(CHAR_CONTROL, _make_cmd(f"{preset}\n"), response=False)
            await asyncio.sleep(0.5)

        await self._client.write_gatt_char(CHAR_CONTROL, _make_cmd("dc001\n"), response=False)
        await asyncio.sleep(0.3)
        await self._client.write_gatt_char(CHAR_CONTROL, _make_cmd("dc001\n"), response=False)

        if self._streaming:
            return True

        # Wait a bit for data to arrive
        await asyncio.sleep(self._config.stream_start_timeout)
        return self._streaming
