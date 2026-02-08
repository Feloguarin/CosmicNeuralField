#!/usr/bin/env python3
"""
Muse S Athena Connector
Based on reverse-engineering from OpenMuse and amused-py projects.

Key discovery: dc001 must be sent TWICE to start streaming!
"""

import asyncio
import struct
from bleak import BleakClient, BleakScanner
from pythonosc import udp_client
from collections import deque
import time

# BLE UUIDs
CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"

# Muse commands
CMD_HALT = bytes([0x02, 0x68, 0x0a])  # h\n - halt
CMD_KEEP_ALIVE = bytes([0x02, 0x6b, 0x0a])  # k\n - keep alive
CMD_VERSION = bytes([0x03, 0x76, 0x31, 0x0a])  # v1\n - version

def make_cmd(text):
    """Create Muse command from text string."""
    encoded = text.encode('utf-8')
    return bytes([len(encoded)]) + encoded

# Presets for Athena
CMD_PRESET_1035 = make_cmd("p1035\n")  # Full sensors (EEG + PPG + IMU)
CMD_PRESET_1041 = make_cmd("p1041\n")  # Alternative preset
CMD_START_DC001 = make_cmd("dc001\n")  # Start streaming (must send twice!)

# Packet types
PKT_EEG_PPG = 0xDF
PKT_IMU = 0xF4

class AthenaConnector:
    def __init__(self, osc_ip="127.0.0.1", osc_port=7000):
        self.osc_client = udp_client.SimpleUDPClient(osc_ip, osc_port)
        self.streaming = False
        self.packet_count = 0
        self.eeg_samples = deque(maxlen=1000)
        self.last_print = 0

    def parse_eeg_packet(self, data):
        """Parse EEG data from packet."""
        # Athena packets may have different format
        # The first byte is typically a packet identifier
        if len(data) < 2:
            return None

        packet_type = data[0]

        if packet_type == PKT_EEG_PPG:
            # EEG + PPG combined packet
            # Need to decode the sample format (typically 12-bit packed)
            return self.decode_eeg_samples(data[1:])
        elif packet_type == PKT_IMU:
            # IMU packet (accelerometer + gyroscope)
            return None  # Skip IMU for now
        else:
            # Try to decode as raw EEG anyway
            return self.decode_eeg_samples(data)

    def decode_eeg_samples(self, data):
        """Decode EEG samples from raw bytes.
        Muse uses 12-bit samples packed in various ways."""
        samples = []

        # Try different decoding strategies
        # Strategy 1: 12-bit samples, big-endian, packed
        if len(data) >= 12:
            # Each 3 bytes contains 2 12-bit samples
            for i in range(0, min(len(data) - 2, 24), 3):
                try:
                    # Extract two 12-bit values from 3 bytes
                    b0, b1, b2 = data[i], data[i+1], data[i+2]
                    sample1 = (b0 << 4) | (b1 >> 4)
                    sample2 = ((b1 & 0x0F) << 8) | b2

                    # Convert from unsigned to signed (-2048 to 2047)
                    if sample1 >= 2048:
                        sample1 -= 4096
                    if sample2 >= 2048:
                        sample2 -= 4096

                    # Convert to microvolts (approximate scaling)
                    uv1 = sample1 * 0.48828125  # Approximate scaling
                    uv2 = sample2 * 0.48828125

                    samples.extend([uv1, uv2])
                except:
                    pass

        return samples if samples else None

    def handle_control(self, sender, data):
        """Handle control channel responses."""
        try:
            text = data[1:].decode('utf-8', errors='ignore').rstrip('\x00')
            if text.strip():
                print(f"  CTRL: {text[:80]}")
        except:
            print(f"  CTRL raw: {data[:20].hex()}")

    def handle_data(self, sender, data):
        """Handle data packets - parse and send to OSC."""
        self.packet_count += 1

        if not self.streaming:
            self.streaming = True
            print(f"\n🧠 DATA STREAMING STARTED!")

        # Parse EEG samples
        samples = self.parse_eeg_packet(data)

        if samples and len(samples) >= 4:
            # Send to OSC in format MuseLab expects: /eeg [ch0, ch1, ch2, ch3]
            # Distribute samples across 4 channels
            for i in range(0, len(samples) - 3, 4):
                eeg_data = samples[i:i+4]
                if len(eeg_data) == 4:
                    self.osc_client.send_message("/muse/eeg", eeg_data)

        # Print status periodically
        now = time.time()
        if now - self.last_print > 2.0:
            self.last_print = now
            pkt_type = data[0] if data else 0
            print(f"  Packets: {self.packet_count:6d} | Type: 0x{pkt_type:02X} | Bytes: {len(data)}")

    async def connect_and_stream(self, device_name=None, duration=60):
        """Connect to Muse Athena and stream data."""
        print("=" * 60)
        print("Muse S Athena Connector")
        print(f"Streaming to OSC: 127.0.0.1:7000")
        print("=" * 60)

        # Scan for device
        print("\nScanning for Muse S Athena...")
        devices = await BleakScanner.discover(timeout=15.0)

        if device_name:
            muse = next((d for d in devices if d.name and device_name in d.name), None)
        else:
            muse = next((d for d in devices if d.name and "MuseS" in d.name), None)

        if not muse:
            print("❌ Muse not found. Make sure:")
            print("   - Headband is powered on")
            print("   - Not connected to phone app")
            return False

        print(f"✓ Found: {muse.name} ({muse.address})")

        async with BleakClient(muse.address, timeout=30.0) as client:
            print(f"✓ Connected: {client.is_connected}")

            # Subscribe to notifications
            await client.start_notify(CHAR_CONTROL, self.handle_control)
            await client.start_notify(CHAR_DATA_1, self.handle_data)
            await client.start_notify(CHAR_DATA_3, self.handle_data)
            print("✓ Subscribed to data channels")

            # Initialize device
            print("\nInitializing...")

            # 1. Send halt command first
            print("  → Sending halt...")
            await client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)
            await asyncio.sleep(0.3)

            # 2. Get version info
            print("  → Getting version...")
            await client.write_gatt_char(CHAR_CONTROL, CMD_VERSION, response=False)
            await asyncio.sleep(0.5)

            # 3. Set preset to full sensors (p1035)
            print("  → Setting preset p1035 (full sensors)...")
            await client.write_gatt_char(CHAR_CONTROL, CMD_PRESET_1035, response=False)
            await asyncio.sleep(0.5)

            # 4. THE KEY: Send dc001 TWICE to start streaming!
            print("  → Sending dc001 (first time)...")
            await client.write_gatt_char(CHAR_CONTROL, CMD_START_DC001, response=False)
            await asyncio.sleep(0.5)

            print("  → Sending dc001 (second time - critical!)...")
            await client.write_gatt_char(CHAR_CONTROL, CMD_START_DC001, response=False)
            await asyncio.sleep(1.0)

            if self.streaming:
                print("\n" + "=" * 60)
                print(f"✓ STREAMING! Capturing for {duration} seconds...")
                print(f"  Data is being sent to MuseLab on port 7000")
                print("=" * 60)

                # Stream for duration, sending keep-alives
                start_time = time.time()
                while time.time() - start_time < duration:
                    await client.write_gatt_char(CHAR_CONTROL, CMD_KEEP_ALIVE, response=False)
                    await asyncio.sleep(5.0)

                # Stop streaming
                await client.write_gatt_char(CHAR_CONTROL, CMD_HALT, response=False)

                print(f"\n\n✓ Streaming complete. Total packets: {self.packet_count}")
                return True
            else:
                print("\n❌ No data received. Trying alternative preset...")

                # Try preset 1041
                await client.write_gatt_char(CHAR_CONTROL, make_cmd("p1041\n"), response=False)
                await asyncio.sleep(0.3)
                await client.write_gatt_char(CHAR_CONTROL, CMD_START_DC001, response=False)
                await asyncio.sleep(0.3)
                await client.write_gatt_char(CHAR_CONTROL, CMD_START_DC001, response=False)
                await asyncio.sleep(2.0)

                if self.streaming:
                    print("✓ Preset 1041 worked!")
                    start_time = time.time()
                    while time.time() - start_time < duration:
                        await client.write_gatt_char(CHAR_CONTROL, CMD_KEEP_ALIVE, response=False)
                        await asyncio.sleep(5.0)
                    return True
                else:
                    print("\n❌ Still no data. The headband may need to be worn.")
                    return False

async def main():
    connector = AthenaConnector(osc_ip="127.0.0.1", osc_port=7000)
    await connector.connect_and_stream(duration=60)

if __name__ == "__main__":
    # Install pythonosc if needed
    try:
        from pythonosc import udp_client
    except ImportError:
        print("Installing python-osc...")
        import subprocess
        subprocess.run(["pip", "install", "python-osc"])
        from pythonosc import udp_client

    asyncio.run(main())
