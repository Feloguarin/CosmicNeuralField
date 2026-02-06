#!/usr/bin/env python3
"""
Muse S Athena → MuseLab Connector
Streams EEG data from Athena to MuseLab via OSC.

Based on OpenMuse protocol reverse engineering.
"""

import asyncio
import struct
import time
import sys
from collections import deque
from datetime import datetime
from bleak import BleakClient, BleakScanner
from pythonosc import udp_client
import numpy as np

# BLE UUIDs
CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"

# Muse commands
CMD_HALT = bytes([0x02, 0x68, 0x0a])  # h\n
CMD_KEEP_ALIVE = bytes([0x02, 0x6b, 0x0a])  # k\n

def make_cmd(text):
    encoded = text.encode('utf-8')
    return bytes([len(encoded)]) + encoded

# Protocol constants (from OpenMuse)
PACKET_HEADER_SIZE = 14
DEVICE_CLOCK_HZ = 256000.0
EEG_SCALE = 1450.0 / 16383.0  # Convert to microvolts

# Sensor configuration
SENSORS = {
    0x11: {"type": "EEG", "n_channels": 4, "n_samples": 4, "rate": 256.0, "data_len": 28},
    0x12: {"type": "EEG", "n_channels": 8, "n_samples": 2, "rate": 256.0, "data_len": 28},
    0x34: {"type": "OPTICS", "n_channels": 4, "n_samples": 3, "rate": 64.0, "data_len": 30},
    0x47: {"type": "ACCGYRO", "n_channels": 6, "n_samples": 3, "rate": 52.0, "data_len": 36},
    0x88: {"type": "BATTERY", "n_channels": 1, "n_samples": 1, "rate": 0.2, "data_len": 188},
}

def bytes_to_bits(data_bytes, n_bytes):
    """Convert bytes to bit array (LSB first)."""
    bits = []
    for byte in data_bytes[:n_bytes]:
        for bit_pos in range(8):
            bits.append((byte >> bit_pos) & 1)
    return bits

def extract_packed_int(bits, bit_start, bit_width):
    """Extract integer from bit array."""
    value = 0
    for bit_idx in range(bit_width):
        if bits[bit_start + bit_idx]:
            value |= 1 << bit_idx
    return value

def decode_eeg_data(data_bytes, n_channels):
    """Decode EEG from 14-bit packed values."""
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
    """Parse a BLE packet and extract sensor data."""
    results = {"EEG": [], "ACCGYRO": [], "OPTICS": [], "BATTERY": []}
    offset = 0

    while offset < len(payload):
        if offset + PACKET_HEADER_SIZE > len(payload):
            break

        pkt_len = payload[offset]
        if offset + pkt_len > len(payload) or pkt_len < PACKET_HEADER_SIZE:
            break

        pkt_bytes = payload[offset:offset + pkt_len]
        pkt_id = pkt_bytes[9]  # Sensor type TAG at byte 9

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


class AthenaMuseLabConnector:
    def __init__(self, osc_ip="127.0.0.1", osc_port=7000):
        self.osc = udp_client.SimpleUDPClient(osc_ip, osc_port)
        self.streaming = False
        self.packet_count = 0
        self.eeg_sample_count = 0
        self.last_status_time = 0
        self.start_time = None

    def handle_control(self, sender, data):
        """Handle control responses."""
        try:
            text = data[1:].decode('utf-8', errors='ignore').rstrip('\x00')
            if text.strip() and '"rc"' not in text:
                print(f"  Device: {text[:60]}")
        except:
            pass

    def handle_data(self, sender, data):
        """Parse packets and send EEG to MuseLab via OSC."""
        self.packet_count += 1

        if not self.streaming:
            self.streaming = True
            self.start_time = time.time()
            print(f"\n🧠 STREAMING STARTED!")

        # Parse the packet
        parsed = parse_packet(data)

        # Send EEG data to MuseLab
        for eeg_array in parsed["EEG"]:
            # eeg_array is shape (n_samples, n_channels)
            for sample in eeg_array:
                # MuseLab expects /muse/eeg with 4 float values
                # Channels: TP9, AF7, AF8, TP10
                if len(sample) >= 4:
                    self.osc.send_message("/muse/eeg", sample[:4].tolist())
                    self.eeg_sample_count += 1

        # Status update every 2 seconds
        now = time.time()
        if now - self.last_status_time > 2.0:
            self.last_status_time = now
            elapsed = now - self.start_time if self.start_time else 0
            rate = self.eeg_sample_count / elapsed if elapsed > 0 else 0
            print(f"  📊 Packets: {self.packet_count:5d} | EEG samples: {self.eeg_sample_count:6d} | Rate: {rate:.1f} Hz")

    async def connect_and_stream(self, duration=300):
        """Connect to Athena and stream to MuseLab."""
        print("=" * 65)
        print("  Muse S Athena → MuseLab Connector")
        print("=" * 65)
        print(f"  Target: OSC 127.0.0.1:7000")
        print(f"  Duration: {duration} seconds")
        print("=" * 65)

        # Scan
        print("\n🔍 Scanning for Muse S Athena...")
        devices = await BleakScanner.discover(timeout=15.0)
        muse = next((d for d in devices if d.name and "MuseS" in d.name), None)

        if not muse:
            print("❌ Muse not found. Make sure:")
            print("   • Headband is powered on")
            print("   • Not connected to phone app")
            return False

        print(f"✓ Found: {muse.name}")

        async with BleakClient(muse.address, timeout=30.0) as client:
            print(f"✓ Connected")

            # Subscribe to data channels
            await client.start_notify(CHAR_CONTROL, self.handle_control)
            await client.start_notify(CHAR_DATA_1, self.handle_data)
            await client.start_notify(CHAR_DATA_3, self.handle_data)
            print("✓ Subscribed to data channels")

            # Initialize
            print("\n⚙️  Initializing...")

            # Halt any existing stream
            await client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)
            await asyncio.sleep(0.3)

            # Get version
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("v1\n"), response=False)
            await asyncio.sleep(0.5)

            # Set preset p1035 (full sensors: EEG + PPG + IMU)
            print("  → Setting preset p1035 (full sensors)...")
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("p1035\n"), response=False)
            await asyncio.sleep(0.5)

            # THE KEY: Send dc001 TWICE to start streaming
            print("  → Starting stream (dc001 x2)...")
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
            await asyncio.sleep(0.3)
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
            await asyncio.sleep(1.0)

            if not self.streaming:
                # Try without preset
                print("  → Trying direct start...")
                await client.write_gatt_char(CHAR_CONTROL, make_cmd("dc001\n"), response=False)
                await asyncio.sleep(1.0)

            if self.streaming:
                print("\n" + "=" * 65)
                print(f"  ✓ STREAMING TO MUSELAB!")
                print(f"  📺 Open MuseLab to see the EEG waveforms")
                print("=" * 65 + "\n")

                # Stream for duration, sending keep-alives
                start = time.time()
                while time.time() - start < duration:
                    await client.write_gatt_char(CHAR_CONTROL, CMD_KEEP_ALIVE, response=False)
                    await asyncio.sleep(5.0)

                # Stop
                await client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)

                elapsed = time.time() - self.start_time
                print(f"\n\n✓ Stream complete!")
                print(f"  Duration: {elapsed:.1f}s")
                print(f"  Packets: {self.packet_count}")
                print(f"  EEG samples: {self.eeg_sample_count}")
                print(f"  Avg rate: {self.eeg_sample_count/elapsed:.1f} Hz")
                return True
            else:
                print("\n❌ No data received.")
                print("   The headband may need to be worn for streaming.")
                return False


async def main():
    connector = AthenaMuseLabConnector(osc_ip="127.0.0.1", osc_port=7000)
    await connector.connect_and_stream(duration=180)  # 3 minutes

if __name__ == "__main__":
    print("\n👋 Starting Muse S Athena → MuseLab connector...")
    print("   Press Ctrl+C to stop\n")

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n\n👋 Stopped by user")
