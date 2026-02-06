#!/usr/bin/env python3
"""
Muse S Athena Protocol Explorer
Captures raw Bluetooth packets to reverse-engineer the data format.
"""

import asyncio
import struct
from datetime import datetime
from bleak import BleakClient, BleakScanner

# Muse S Athena characteristics (discovered earlier)
MUSE_SERVICE = "0000fe8d-0000-1000-8000-00805f9b34fb"
CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"  # notify, write-without-response
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"   # notify
CHAR_DATA_2 = "273e0014-4c4d-454d-96be-f03bac821358"   # indicate, write
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"   # notify, write-without-response

# Known Muse command bytes (from older protocol, may still work)
MUSE_CMD_KEEP_ALIVE = bytes([0x02, 0x6b, 0x0a])  # "k\n"
MUSE_CMD_VERSION = bytes([0x03, 0x76, 0x31, 0x0a])  # "v1\n"
MUSE_CMD_PRESET_20 = bytes([0x04, 0x70, 0x32, 0x30, 0x0a])  # "p20\n" - preset 20
MUSE_CMD_PRESET_21 = bytes([0x04, 0x70, 0x32, 0x31, 0x0a])  # "p21\n" - preset 21 (PPG)
MUSE_CMD_START = bytes([0x02, 0x64, 0x0a])  # "d\n" - start streaming
MUSE_CMD_STOP = bytes([0x02, 0x68, 0x0a])  # "h\n" - halt streaming
MUSE_CMD_RESUME = bytes([0x02, 0x72, 0x0a])  # "r\n" - resume

packet_counts = {
    "control": 0,
    "data_1": 0,
    "data_2": 0,
    "data_3": 0,
}

def hexdump(data, prefix=""):
    """Pretty print bytes as hex."""
    hex_str = " ".join(f"{b:02x}" for b in data)
    ascii_str = "".join(chr(b) if 32 <= b < 127 else "." for b in data)
    return f"{prefix}[{len(data):3d}] {hex_str}  |{ascii_str}|"

def handle_control(sender, data):
    """Handle control channel notifications."""
    packet_counts["control"] += 1
    print(f"CTRL #{packet_counts['control']:4d}: {hexdump(data)}")

def handle_data_1(sender, data):
    """Handle data channel 1 notifications."""
    packet_counts["data_1"] += 1
    if packet_counts["data_1"] <= 20 or packet_counts["data_1"] % 100 == 0:
        print(f"DAT1 #{packet_counts['data_1']:4d}: {hexdump(data)}")

def handle_data_2(sender, data):
    """Handle data channel 2 notifications."""
    packet_counts["data_2"] += 1
    print(f"DAT2 #{packet_counts['data_2']:4d}: {hexdump(data)}")

def handle_data_3(sender, data):
    """Handle data channel 3 notifications."""
    packet_counts["data_3"] += 1
    if packet_counts["data_3"] <= 20 or packet_counts["data_3"] % 100 == 0:
        print(f"DAT3 #{packet_counts['data_3']:4d}: {hexdump(data)}")

async def main():
    print("=" * 60)
    print("Muse S Athena Protocol Explorer")
    print("=" * 60)

    # Scan for device
    print("\nScanning for MuseS-C409...")
    devices = await BleakScanner.discover(timeout=10.0)
    muse = next((d for d in devices if d.name and "MuseS" in d.name), None)

    if not muse:
        print("ERROR: Muse not found. Make sure it's on and not connected to phone.")
        return

    print(f"Found: {muse.name} ({muse.address})")

    async with BleakClient(muse.address) as client:
        print(f"Connected: {client.is_connected}")

        # Subscribe to all notify characteristics
        print("\nSubscribing to characteristics...")

        try:
            await client.start_notify(CHAR_CONTROL, handle_control)
            print(f"  ✓ Subscribed to control channel")
        except Exception as e:
            print(f"  ✗ Control channel: {e}")

        try:
            await client.start_notify(CHAR_DATA_1, handle_data_1)
            print(f"  ✓ Subscribed to data channel 1")
        except Exception as e:
            print(f"  ✗ Data channel 1: {e}")

        try:
            await client.start_notify(CHAR_DATA_3, handle_data_3)
            print(f"  ✓ Subscribed to data channel 3")
        except Exception as e:
            print(f"  ✗ Data channel 3: {e}")

        # Try sending commands to start streaming
        print("\nSending initialization commands...")

        # Ask for version info
        try:
            await client.write_gatt_char(CHAR_CONTROL, MUSE_CMD_VERSION, response=False)
            print("  → Sent version request")
            await asyncio.sleep(0.5)
        except Exception as e:
            print(f"  ✗ Version request failed: {e}")

        # Set preset (try preset 20 for EEG)
        try:
            await client.write_gatt_char(CHAR_CONTROL, MUSE_CMD_PRESET_20, response=False)
            print("  → Sent preset 20 (EEG mode)")
            await asyncio.sleep(0.5)
        except Exception as e:
            print(f"  ✗ Preset command failed: {e}")

        # Start streaming
        try:
            await client.write_gatt_char(CHAR_CONTROL, MUSE_CMD_START, response=False)
            print("  → Sent START command")
        except Exception as e:
            print(f"  ✗ Start command failed: {e}")

        print("\n" + "=" * 60)
        print("Capturing packets for 30 seconds...")
        print("Put the headband ON YOUR FOREHEAD for EEG data")
        print("=" * 60 + "\n")

        # Keep connection alive and capture packets
        start_time = asyncio.get_event_loop().time()
        try:
            while asyncio.get_event_loop().time() - start_time < 30:
                # Send keep-alive every 5 seconds
                if int(asyncio.get_event_loop().time() - start_time) % 5 == 0:
                    try:
                        await client.write_gatt_char(CHAR_CONTROL, MUSE_CMD_KEEP_ALIVE, response=False)
                    except:
                        pass
                await asyncio.sleep(0.1)
        except KeyboardInterrupt:
            print("\nStopped by user")

        # Stop streaming
        try:
            await client.write_gatt_char(CHAR_CONTROL, MUSE_CMD_STOP, response=False)
            print("\n→ Sent STOP command")
        except:
            pass

        print("\n" + "=" * 60)
        print("Summary:")
        print(f"  Control packets: {packet_counts['control']}")
        print(f"  Data 1 packets:  {packet_counts['data_1']}")
        print(f"  Data 2 packets:  {packet_counts['data_2']}")
        print(f"  Data 3 packets:  {packet_counts['data_3']}")
        print("=" * 60)

if __name__ == "__main__":
    asyncio.run(main())
