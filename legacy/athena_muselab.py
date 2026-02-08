#!/usr/bin/env python3
"""
Muse S Athena -> MuseLab Connector.

Streams EEG data from a Muse S Athena headset to MuseLab via OSC.
"""

import argparse
import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any, Optional

import numpy as np
from bleak import BleakClient, BleakError, BleakScanner

try:
    from pythonosc import udp_client
except ImportError as exc:
    raise SystemExit("Missing dependency: pip install python-osc") from exc


logger = logging.getLogger("athena_muselab")


# BLE UUIDs
CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"

# Muse commands
CMD_HALT = bytes([0x02, 0x68, 0x0A])  # h\n
CMD_KEEP_ALIVE = bytes([0x02, 0x6B, 0x0A])  # k\n

# Protocol constants
PACKET_HEADER_SIZE = 14
EEG_SCALE = 1450.0 / 16383.0

SENSORS = {
    0x11: {"type": "EEG", "n_channels": 4, "data_len": 28},
    0x12: {"type": "EEG", "n_channels": 8, "data_len": 28},
    0x34: {"type": "OPTICS", "n_channels": 4, "data_len": 30},
    0x47: {"type": "ACCGYRO", "n_channels": 6, "data_len": 36},
    0x88: {"type": "BATTERY", "n_channels": 1, "data_len": 188},
}


def make_cmd(text: str) -> bytes:
    encoded = text.encode("utf-8")
    return bytes([len(encoded)]) + encoded


def bytes_to_bits(data_bytes: bytes, n_bytes: int) -> list[int]:
    """Convert bytes to a little-endian bit list."""
    bits: list[int] = []
    for byte in data_bytes[:n_bytes]:
        for bit_pos in range(8):
            bits.append((byte >> bit_pos) & 1)
    return bits


def extract_packed_int(bits: list[int], bit_start: int, bit_width: int) -> int:
    """Extract an integer from packed little-endian bits."""
    value = 0
    for bit_idx in range(bit_width):
        if bits[bit_start + bit_idx]:
            value |= 1 << bit_idx
    return value


def decode_eeg_data(data_bytes: bytes, n_channels: int) -> Optional[np.ndarray]:
    """Decode 14-bit packed EEG samples."""
    if len(data_bytes) < 28:
        return None

    n_samples = 4 if n_channels == 4 else 2
    bits = bytes_to_bits(data_bytes, 28)
    eeg = np.zeros((n_samples, n_channels), dtype=np.float32)

    for sample_idx in range(n_samples):
        for channel_idx in range(n_channels):
            bit_start = (sample_idx * n_channels + channel_idx) * 14
            int_value = extract_packed_int(bits, bit_start, 14)

            # Convert 14-bit two's complement to signed integer.
            if int_value >= 8192:
                int_value -= 16384

            eeg[sample_idx, channel_idx] = int_value * EEG_SCALE

    return eeg


def parse_packet(payload: bytes) -> list[np.ndarray]:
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

        pkt = payload[offset : offset + pkt_len]
        pkt_id = pkt[9]
        config = SENSORS.get(pkt_id)

        if config and config["type"] == "EEG":
            data_section = pkt[PACKET_HEADER_SIZE:]
            if len(data_section) >= config["data_len"]:
                decoded = decode_eeg_data(data_section[:28], config["n_channels"])
                if decoded is not None:
                    eeg_packets.append(decoded)

        offset += pkt_len

    return eeg_packets


@dataclass(frozen=True)
class ConnectorConfig:
    osc_ip: str = "127.0.0.1"
    osc_port: int = 7000
    duration: float = 180.0
    scan_timeout: float = 15.0
    connect_timeout: float = 30.0
    keep_alive_interval: float = 5.0
    stream_start_timeout: float = 4.0
    status_interval: float = 2.0
    device_name_substring: str = "MuseS"


class AthenaMuseLabConnector:
    def __init__(self, config: ConnectorConfig):
        self.config = config
        self.osc = udp_client.SimpleUDPClient(config.osc_ip, config.osc_port)

        self.streaming = False
        self.packet_count = 0
        self.eeg_sample_count = 0
        self.start_time: Optional[float] = None
        self.last_status_time = 0.0
        self._stream_started = asyncio.Event()

    def _reset_stats(self) -> None:
        self.streaming = False
        self.packet_count = 0
        self.eeg_sample_count = 0
        self.start_time = None
        self.last_status_time = 0.0
        self._stream_started.clear()

    def handle_control(self, _sender: Any, data: bytearray) -> None:
        """Handle control channel responses."""
        try:
            text = bytes(data[1:]).decode("utf-8", errors="ignore").rstrip("\x00")
        except Exception:
            return

        if not text.strip():
            return

        if '"rc":255' in text:
            logger.warning("Headset reports not ready (wear the headband with good skin contact).")
            return
        if '"rc":0' in text:
            logger.debug("Command acknowledged.")
            return
        if '"rc"' in text:
            logger.warning("Control response: %s", text[:120])
            return

        logger.info("Device: %s", text[:120])

    def handle_data(self, _sender: Any, data: bytearray) -> None:
        """Parse incoming data packets and forward EEG to OSC."""
        self.packet_count += 1

        if not self.streaming:
            self.streaming = True
            self.start_time = time.time()
            self._stream_started.set()
            logger.info("Streaming started.")

        eeg_packets = parse_packet(bytes(data))
        for eeg_array in eeg_packets:
            for sample in eeg_array:
                if len(sample) >= 4:
                    self.osc.send_message("/muse/eeg", sample[:4].tolist())
                    self.eeg_sample_count += 1

        now = time.time()
        if now - self.last_status_time >= self.config.status_interval:
            self.last_status_time = now
            elapsed = now - self.start_time if self.start_time else 0.0
            rate = self.eeg_sample_count / elapsed if elapsed > 0 else 0.0
            logger.info(
                "Packets=%d | EEG samples=%d | Rate=%.1f Hz",
                self.packet_count,
                self.eeg_sample_count,
                rate,
            )

    async def _send_cmd(
        self,
        client: BleakClient,
        payload: bytes,
        *,
        label: Optional[str] = None,
        sleep_s: float = 0.0,
    ) -> None:
        if label:
            logger.info(label)
        await client.write_gatt_char(CHAR_CONTROL, payload, response=False)
        if sleep_s > 0:
            await asyncio.sleep(sleep_s)

    async def _attempt_start(self, client: BleakClient, preset: Optional[str]) -> bool:
        """Try to start streaming once, optionally with a preset command."""
        if self.streaming:
            return True

        self._stream_started.clear()

        if preset:
            await self._send_cmd(
                client,
                make_cmd(f"{preset}\n"),
                label=f"Setting preset {preset}...",
                sleep_s=0.5,
            )

        await self._send_cmd(client, make_cmd("dc001\n"), label="Sending dc001 (1/2)...", sleep_s=0.3)
        await self._send_cmd(client, make_cmd("dc001\n"), label="Sending dc001 (2/2)...")

        if self.streaming:
            return True

        try:
            await asyncio.wait_for(self._stream_started.wait(), timeout=self.config.stream_start_timeout)
            return True
        except TimeoutError:
            return self.streaming

    async def _scan_for_device(self) -> Optional[Any]:
        logger.info("Scanning for Muse S Athena (timeout %.1fs)...", self.config.scan_timeout)
        try:
            devices = await BleakScanner.discover(timeout=self.config.scan_timeout)
        except (BleakError, OSError) as exc:
            logger.error("BLE scan failed: %s", exc)
            return None
        return next(
            (
                d
                for d in devices
                if d.name and self.config.device_name_substring.lower() in d.name.lower()
            ),
            None,
        )

    async def _initialize_device(self, client: BleakClient) -> bool:
        await client.start_notify(CHAR_CONTROL, self.handle_control)
        await client.start_notify(CHAR_DATA_1, self.handle_data)
        await client.start_notify(CHAR_DATA_3, self.handle_data)
        logger.info("Subscribed to control/data channels.")

        await self._send_cmd(client, CMD_HALT, label="Sending halt...", sleep_s=0.3)
        await self._send_cmd(client, make_cmd("v1\n"), label="Requesting version...", sleep_s=0.5)

        if await self._attempt_start(client, "p1035"):
            return True

        logger.warning("No stream yet after p1035 attempt. Trying direct start...")
        if await self._attempt_start(client, None):
            return True

        logger.warning("No stream yet after direct start. Trying fallback preset p1041...")
        if await self._attempt_start(client, "p1041"):
            return True

        return False

    async def _stream_loop(self, client: BleakClient) -> bool:
        logger.info(
            "Streaming EEG to OSC %s:%d for %.1f seconds.",
            self.config.osc_ip,
            self.config.osc_port,
            self.config.duration,
        )

        deadline = time.time() + self.config.duration
        while time.time() < deadline:
            try:
                await client.write_gatt_char(CHAR_CONTROL, CMD_KEEP_ALIVE, response=False)
            except (BleakError, OSError) as exc:
                logger.error("Keep-alive failed: %s", exc)
                return False
            await asyncio.sleep(self.config.keep_alive_interval)

        return True

    async def _stop_notifications(self, client: BleakClient) -> None:
        for char in (CHAR_CONTROL, CHAR_DATA_1, CHAR_DATA_3):
            try:
                await client.stop_notify(char)
            except Exception:
                pass

    async def connect_and_stream(self) -> bool:
        self._reset_stats()
        logger.info("Muse S Athena -> MuseLab Connector")
        logger.info("Target OSC: %s:%d", self.config.osc_ip, self.config.osc_port)
        logger.info("Duration: %.1fs", self.config.duration)

        muse = await self._scan_for_device()
        if not muse:
            logger.error("Muse not found, or BLE is unavailable in this runtime.")
            logger.error("Ensure Bluetooth is enabled and the headset is powered on and not connected to phone apps.")
            return False

        logger.info("Found device: %s (%s)", muse.name, muse.address)

        try:
            async with BleakClient(muse.address, timeout=self.config.connect_timeout) as client:
                logger.info("Connected.")
                started = await self._initialize_device(client)

                if not started:
                    logger.error("No EEG stream detected. Wear the headband and retry.")
                    await self._send_cmd(client, CMD_HALT)
                    await self._stop_notifications(client)
                    return False

                stream_ok = await self._stream_loop(client)
                await self._send_cmd(client, CMD_HALT, label="Stopping stream...")
                await self._stop_notifications(client)
                return stream_ok
        except (BleakError, OSError) as exc:
            logger.error("BLE error: %s", exc)
            return False
        finally:
            if self.start_time:
                elapsed = max(0.0, time.time() - self.start_time)
                rate = self.eeg_sample_count / elapsed if elapsed > 0 else 0.0
                logger.info(
                    "Summary: elapsed=%.1fs | packets=%d | eeg_samples=%d | avg_rate=%.1f Hz",
                    elapsed,
                    self.packet_count,
                    self.eeg_sample_count,
                    rate,
                )
            else:
                logger.info(
                    "Summary: no stream captured | packets=%d | eeg_samples=%d",
                    self.packet_count,
                    self.eeg_sample_count,
                )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Stream Muse S Athena EEG to MuseLab over OSC.")
    parser.add_argument("--osc-ip", default="127.0.0.1", help="OSC destination IP (default: 127.0.0.1)")
    parser.add_argument("--osc-port", type=int, default=7000, help="OSC destination port (default: 7000)")
    parser.add_argument("--duration", type=float, default=180.0, help="Stream duration in seconds")
    parser.add_argument("--scan-timeout", type=float, default=15.0, help="BLE scan timeout in seconds")
    parser.add_argument("--connect-timeout", type=float, default=30.0, help="BLE connect timeout in seconds")
    parser.add_argument("--keepalive", type=float, default=5.0, help="Keep-alive interval in seconds")
    parser.add_argument(
        "--device-filter",
        default="MuseS",
        help="Substring used to match the headset name during scan",
    )
    parser.add_argument("--verbose", action="store_true", help="Enable debug logs")
    return parser.parse_args()


async def main() -> int:
    args = parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    config = ConnectorConfig(
        osc_ip=args.osc_ip,
        osc_port=args.osc_port,
        duration=args.duration,
        scan_timeout=args.scan_timeout,
        connect_timeout=args.connect_timeout,
        keep_alive_interval=args.keepalive,
        device_name_substring=args.device_filter,
    )
    connector = AthenaMuseLabConnector(config)
    ok = await connector.connect_and_stream()
    return 0 if ok else 1


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except KeyboardInterrupt:
        logger.info("Stopped by user.")
