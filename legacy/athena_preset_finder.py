#!/usr/bin/env python3
"""
Muse S Athena Preset Finder
Tries different presets to find which ones enable data streaming.
"""

import asyncio
from bleak import BleakClient, BleakScanner

CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"

data_received = False
data_packets = []

def make_cmd(text):
    """Create Muse command from text string."""
    encoded = text.encode('utf-8')
    return bytes([len(encoded)]) + encoded

def handle_control(sender, data):
    """Handle control channel."""
    try:
        # Skip first byte (length), parse JSON-ish response
        text = data[1:].decode('utf-8', errors='ignore').rstrip('\x00')
        print(f"  Response: {text}")
    except:
        print(f"  Raw: {data.hex()}")

def handle_data(sender, data):
    """Handle data packets."""
    global data_received, data_packets
    data_received = True
    data_packets.append(data)
    if len(data_packets) <= 5:
        print(f"  DATA: {data[:20].hex()}... ({len(data)} bytes)")

async def try_preset(client, preset_num):
    """Try a specific preset and see if data flows."""
    global data_received, data_packets
    data_received = False
    data_packets = []

    print(f"\n--- Trying preset {preset_num} ---")

    # Send preset command
    cmd = make_cmd(f"p{preset_num}\n")
    await client.write_gatt_char(CHAR_CONTROL, cmd, response=False)
    await asyncio.sleep(0.3)

    # Start streaming
    cmd = make_cmd("d\n")
    await client.write_gatt_char(CHAR_CONTROL, cmd, response=False)
    await asyncio.sleep(1.5)

    # Stop
    cmd = make_cmd("h\n")
    await client.write_gatt_char(CHAR_CONTROL, cmd, response=False)
    await asyncio.sleep(0.2)

    if data_received:
        print(f"  ✓ PRESET {preset_num} WORKS! Got {len(data_packets)} packets")
        return True
    else:
        print(f"  ✗ No data")
        return False

async def main():
    print("Muse S Athena Preset Finder")
    print("=" * 50)

    # Scan
    print("\nScanning...")
    devices = await BleakScanner.discover(timeout=10.0)
    muse = next((d for d in devices if d.name and "MuseS" in d.name), None)

    if not muse:
        print("Muse not found!")
        return

    print(f"Found: {muse.name}")

    async with BleakClient(muse.address) as client:
        print(f"Connected: {client.is_connected}")

        # Subscribe
        await client.start_notify(CHAR_CONTROL, handle_control)
        await client.start_notify(CHAR_DATA_1, handle_data)
        await client.start_notify(CHAR_DATA_3, handle_data)

        # Try various presets (common Muse presets)
        presets_to_try = [
            # Standard Muse presets
            "ab",    # Athena-specific?
            "ae",    # Athena EEG?
            "50",    # Muse 2016 EEG only
            "51",    # Muse 2016 EEG + Accel
            "52",    # Muse 2016 all sensors
            "53",    # Muse 2 preset
            "54",    # Muse S preset
            "60",    # Newer preset
            "61",
            "62",
            "63",
            "64",
            "70",    # Protocol v7 presets?
            "71",
            "72",
            "14",    # Legacy
            "20",
            "21",
            "22",
            "23",
            "31",
            "32",
            "35",
        ]

        working_presets = []

        for preset in presets_to_try:
            works = await try_preset(client, preset)
            if works:
                working_presets.append(preset)

        # Also try just starting without preset
        print("\n--- Trying start without preset ---")
        data_received = False
        data_packets = []
        cmd = make_cmd("d\n")
        await client.write_gatt_char(CHAR_CONTROL, cmd, response=False)
        await asyncio.sleep(1.5)
        cmd = make_cmd("h\n")
        await client.write_gatt_char(CHAR_CONTROL, cmd, response=False)

        if data_received:
            print(f"  ✓ Direct start WORKS! Got {len(data_packets)} packets")
            working_presets.append("(direct)")

        # Try "s" command (might be start for newer protocol)
        print("\n--- Trying 's' command ---")
        data_received = False
        data_packets = []
        cmd = make_cmd("s\n")
        await client.write_gatt_char(CHAR_CONTROL, cmd, response=False)
        await asyncio.sleep(1.5)
        cmd = make_cmd("h\n")
        await client.write_gatt_char(CHAR_CONTROL, cmd, response=False)

        if data_received:
            print(f"  ✓ 's' command WORKS! Got {len(data_packets)} packets")
            working_presets.append("(s command)")

        print("\n" + "=" * 50)
        print("WORKING PRESETS:", working_presets if working_presets else "None found")
        print("=" * 50)

if __name__ == "__main__":
    asyncio.run(main())
