#!/usr/bin/env python3
"""
Muse S Athena → Brain Wave Visualizer
Streams EEG data from Athena via BLE, computes frequency band powers,
and broadcasts to a WebGL visualizer via WebSocket.

Also optionally sends OSC to MuseLab.
"""

import asyncio
import json
import struct
import time
import sys
import os
import webbrowser
import threading
from collections import deque
from datetime import datetime

import numpy as np
from bleak import BleakClient, BleakScanner

try:
    import websockets
    # websockets < 13 uses websockets.serve directly
    # websockets >= 13 moved to websockets.asyncio.server.serve
    try:
        from websockets.asyncio.server import serve as ws_serve
    except (ImportError, ModuleNotFoundError):
        ws_serve = websockets.serve
except ImportError:
    print("Missing dependency: pip install websockets")
    sys.exit(1)

try:
    from pythonosc import udp_client
    HAS_OSC = True
except ImportError:
    HAS_OSC = False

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
            data[sample_idx, channel_idx] = int_value * EEG_SCALE
    return data

def parse_packet(payload):
    results = {"EEG": [], "ACCGYRO": [], "OPTICS": [], "BATTERY": []}
    offset = 0
    while offset < len(payload):
        if offset + PACKET_HEADER_SIZE > len(payload):
            break
        pkt_len = payload[offset]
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
# EEG Processor: rolling FFT → frequency band powers + metrics
# ---------------------------------------------------------------------------
class EEGProcessor:
    SAMPLE_RATE = 256.0
    BUFFER_SIZE = 256  # 1 second of data

    # Frequency bands (Hz)
    BANDS = {
        "delta": (1.0, 4.0),
        "theta": (4.0, 8.0),
        "alpha": (8.0, 13.0),
        "beta":  (13.0, 30.0),
        "gamma": (30.0, 50.0),
    }

    def __init__(self, n_channels=4):
        self.n_channels = n_channels
        self.buffers = [deque(maxlen=self.BUFFER_SIZE) for _ in range(n_channels)]
        self.window = np.hanning(self.BUFFER_SIZE)
        self.freqs = np.fft.rfftfreq(self.BUFFER_SIZE, 1.0 / self.SAMPLE_RATE)

    def add_samples(self, eeg_array):
        """Add samples from decoded EEG data. eeg_array shape: (n_samples, n_channels)."""
        for sample in eeg_array:
            for ch in range(min(self.n_channels, len(sample))):
                self.buffers[ch].append(sample[ch])

    def is_ready(self):
        return all(len(b) >= self.BUFFER_SIZE for b in self.buffers)

    def compute_bands(self):
        """Compute relative power in each frequency band, averaged across channels."""
        if not self.is_ready():
            return None

        all_band_powers = {name: [] for name in self.BANDS}
        per_channel_raw = []

        for ch in range(self.n_channels):
            signal = np.array(self.buffers[ch], dtype=np.float64)
            # Remove DC offset
            signal = signal - np.mean(signal)
            # Apply Hanning window
            windowed = signal * self.window
            # FFT
            spectrum = np.abs(np.fft.rfft(windowed)) ** 2
            total_power = np.sum(spectrum[1:])  # exclude DC

            if total_power < 1e-10:
                for name in self.BANDS:
                    all_band_powers[name].append(0.0)
                per_channel_raw.append(float(np.std(signal)))
                continue

            for name, (lo, hi) in self.BANDS.items():
                mask = (self.freqs >= lo) & (self.freqs < hi)
                band_power = np.sum(spectrum[mask]) / total_power
                all_band_powers[name].append(float(band_power))

            per_channel_raw.append(float(np.std(signal)))

        # Average across channels
        avg_bands = {name: float(np.mean(vals)) for name, vals in all_band_powers.items()}

        # Derived metrics
        alpha = avg_bands["alpha"]
        beta = avg_bands["beta"]
        theta = avg_bands["theta"]

        focus = min(1.0, beta / max(alpha, 0.01) / 3.0)  # normalized 0-1
        calm = min(1.0, (alpha + theta) * 1.5)            # normalized 0-1

        return {
            "bands": avg_bands,
            "raw": per_channel_raw,  # per-channel RMS (TP9, AF7, AF8, TP10)
            "focus": round(focus, 3),
            "calm": round(calm, 3),
        }


# ---------------------------------------------------------------------------
# Athena Visualizer Connector
# ---------------------------------------------------------------------------
class AthenaVisualizerConnector:
    def __init__(self, ws_port=8765, osc_ip="127.0.0.1", osc_port=7000, enable_osc=True):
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
        self.broadcast_interval = 1.0 / 30.0  # ~30 fps
        self._data_mode = "live"  # "live" or "demo"

    # -- BLE callbacks -------------------------------------------------------

    def handle_control(self, sender, data):
        try:
            text = data[1:].decode('utf-8', errors='ignore').rstrip('\x00')
            if text.strip() and '"rc"' not in text:
                print(f"  Device: {text[:60]}")
        except:
            pass

    def handle_data(self, sender, data):
        self.packet_count += 1

        if not self.streaming:
            self.streaming = True
            self.start_time = time.time()
            print(f"\n  STREAMING STARTED!")

        parsed = parse_packet(data)

        for eeg_array in parsed["EEG"]:
            # Feed into FFT processor
            self.processor.add_samples(eeg_array)

            # Also send to MuseLab if enabled
            if self.osc:
                for sample in eeg_array:
                    if len(sample) >= 4:
                        self.osc.send_message("/muse/eeg", sample[:4].tolist())

            self.eeg_sample_count += eeg_array.shape[0] * eeg_array.shape[1] // 4

        # Compute band powers and prepare WebSocket broadcast
        now = time.time()
        if now - self.last_broadcast_time >= self.broadcast_interval:
            self.last_broadcast_time = now
            result = self.processor.compute_bands()
            if result is not None:
                self.latest_data = result

        # Status update every 5 seconds
        if now - self.last_status_time > 5.0:
            self.last_status_time = now
            elapsed = now - self.start_time if self.start_time else 0
            rate = self.eeg_sample_count / elapsed if elapsed > 0 else 0
            clients = len(self.ws_clients)
            print(f"  Packets: {self.packet_count:5d} | EEG: {self.eeg_sample_count:6d} | "
                  f"{rate:.0f} Hz | WS clients: {clients}")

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
            except:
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
        print(f"  WebSocket client connected: {remote}")
        try:
            async for message in websocket:
                pass  # We don't expect messages from the client
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            self.ws_clients.discard(websocket)
            print(f"  WebSocket client disconnected: {remote}")

    async def ws_broadcast_loop(self):
        """Broadcast latest brain data to all connected WebSocket clients at ~30fps."""
        while True:
            if self.latest_data and self.ws_clients:
                msg = {"type": "eeg", **self.latest_data, "mode": self._data_mode}
                await self._send_to_clients(msg)
            await asyncio.sleep(self.broadcast_interval)

    # -- Main BLE connection -------------------------------------------------

    async def connect_and_stream(self, duration=600):
        """Connect to Athena, start WebSocket server, and stream."""
        print("=" * 65)
        print("  Muse S Athena -> Brain Wave Visualizer")
        print("=" * 65)
        print(f"  WebSocket: ws://localhost:{self.ws_port}")
        if self.enable_osc:
            print(f"  OSC: 127.0.0.1:7000 (MuseLab)")
        print(f"  Duration: {duration} seconds")
        print("=" * 65)

        # Start WebSocket server
        ws_server = await ws_serve(self.ws_handler, "localhost", self.ws_port)
        print(f"\n  WebSocket server listening on port {self.ws_port}")

        # Start broadcast loop
        broadcast_task = asyncio.create_task(self.ws_broadcast_loop())

        # Open visualizer in browser
        html_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "visualizer.html")
        if os.path.exists(html_path):
            file_url = f"file://{html_path}"
            print(f"  Opening visualizer: {file_url}")
            webbrowser.open(file_url)
        else:
            print(f"  WARNING: visualizer.html not found at {html_path}")

        # Scan for Muse — broadcast progress every ~2 seconds
        print("\n  Scanning for Muse S Athena...")
        scan_timeout = 15.0
        scan_interval = 2.0
        muse = None
        elapsed_scan = 0.0

        while elapsed_scan < scan_timeout:
            progress = elapsed_scan / scan_timeout
            await self.broadcast_state("scanning", progress=round(progress, 2))
            print(f"  Scanning... {int(progress * 100)}%")

            devices = await BleakScanner.discover(timeout=scan_interval)
            muse = next((d for d in devices if d.name and "MuseS" in d.name), None)
            if muse:
                break
            elapsed_scan += scan_interval

        if not muse:
            await self.broadcast_state("scanning", progress=1.0)
            print("  Muse not found. Make sure:")
            print("   - Headband is powered on")
            print("   - Not connected to phone app")
            # Keep WS server running for demo mode
            print("\n  Running in DEMO MODE (synthetic data)...")
            self._data_mode = "demo"
            await self.broadcast_state("demo")
            await self._demo_mode(duration)
            broadcast_task.cancel()
            ws_server.close()
            return False

        print(f"  Found: {muse.name}")
        await self.broadcast_state("found", device=muse.name)
        await asyncio.sleep(0.8)

        await self.broadcast_state("connecting")
        async with BleakClient(muse.address, timeout=30.0) as client:
            print(f"  Connected")

            # Subscribe to data channels
            await client.start_notify(CHAR_CONTROL, self.handle_control)
            await client.start_notify(CHAR_DATA_1, self.handle_data)
            await client.start_notify(CHAR_DATA_3, self.handle_data)
            print("  Subscribed to data channels")

            # Initialize
            print("\n  Initializing...")
            await self.broadcast_state("initializing")

            await client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)
            await asyncio.sleep(0.3)

            await client.write_gatt_char(CHAR_CONTROL, make_cmd("v1\n"), response=False)
            await asyncio.sleep(0.5)

            print("  Setting preset p1035 (full sensors)...")
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("p1035\n"), response=False)
            await asyncio.sleep(0.5)

            print("  Starting stream (dc001 x2)...")
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
            await asyncio.sleep(0.3)
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
            await asyncio.sleep(1.0)

            if not self.streaming:
                print("  Trying direct start...")
                await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
                await asyncio.sleep(1.0)

            if self.streaming:
                print("\n" + "=" * 65)
                print("  STREAMING TO VISUALIZER!")
                print("  Open browser to see your brain waves")
                print("=" * 65 + "\n")
                self._data_mode = "live"
                await self.broadcast_state("streaming")

                start = time.time()
                while time.time() - start < duration:
                    await client.write_gatt_char(CHAR_CONTROL, CMD_KEEP_ALIVE, response=False)
                    await asyncio.sleep(5.0)

                await client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)

                elapsed = time.time() - self.start_time
                print(f"\n  Stream complete!")
                print(f"  Duration: {elapsed:.1f}s | Packets: {self.packet_count} | "
                      f"EEG: {self.eeg_sample_count}")
            else:
                print("\n  No data received. Headband may need to be worn.")

        broadcast_task.cancel()
        ws_server.close()
        return self.streaming

    async def _demo_mode(self, duration=600):
        """Generate synthetic brain data for testing without headset."""
        print("  Generating synthetic brain waves...\n")
        t = 0.0
        dt = 1.0 / 256.0
        start = time.time()

        while time.time() - start < duration:
            # Generate 4 samples of synthetic EEG
            samples = np.zeros((4, 4), dtype=np.float32)
            for i in range(4):
                tt = t + i * dt
                for ch in range(4):
                    # Mix of frequency components with some randomness
                    phase = ch * 0.5
                    samples[i, ch] = (
                        8.0 * np.sin(2 * np.pi * 2.0 * tt + phase) +    # delta
                        5.0 * np.sin(2 * np.pi * 6.0 * tt + phase) +    # theta
                        10.0 * np.sin(2 * np.pi * 10.0 * tt + phase) +  # alpha
                        3.0 * np.sin(2 * np.pi * 20.0 * tt + phase) +   # beta
                        1.0 * np.sin(2 * np.pi * 40.0 * tt + phase) +   # gamma
                        np.random.randn() * 2.0                          # noise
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
    connector = AthenaVisualizerConnector(
        ws_port=8765,
        osc_ip="127.0.0.1",
        osc_port=7000,
        enable_osc=True,
    )
    await connector.connect_and_stream(duration=600)  # 10 minutes


if __name__ == "__main__":
    print("\n  Starting Muse S Athena -> Brain Wave Visualizer...")
    print("  Press Ctrl+C to stop\n")

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n  Stopped by user")
