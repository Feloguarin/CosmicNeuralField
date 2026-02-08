#!/usr/bin/env python3
"""
Muse S Athena Streaming
Waits for headset to be worn, then streams data.
"""

import asyncio
from bleak import BleakClient, BleakScanner
from datetime import datetime

CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"

data_count = 0
streaming = False

def make_cmd(text):
    encoded = text.encode('utf-8')
    return bytes([len(encoded)]) + encoded

def handle_control(sender, data):
    try:
        text = data[1:].decode('utf-8', errors='ignore').rstrip('\x00')
        if '"rc"' in text:
            # Extract rc value
            import re
            match = re.search(r'"rc":(\d+)', text)
            if match:
                rc = int(match.group(1))
                if rc == 0:
                    print(f"  ✓ Command OK")
                elif rc == 255:
                    print(f"  ⚠ Not ready (put headband on forehead)")
                elif rc == 69:
                    print(f"  ✗ Invalid preset")
                elif rc == 97:
                    print(f"  ✗ Invalid command")
                else:
                    print(f"  ? RC={rc}")
        elif text.strip() and not text.startswith('{'):
            print(f"  Info: {text[:60]}")
    except:
        pass

def handle_data(sender, data):
    global data_count, streaming
    data_count += 1
    if not streaming:
        streaming = True
        print(f"\n🧠 DATA STREAMING STARTED!")
    if data_count <= 5 or data_count % 500 == 0:
        print(f"  Packet #{data_count}: {len(data)} bytes - {data[:16].hex()}...")

async def main():
    print("=" * 60)
    print("Muse S Athena Streamer")
    print("=" * 60)
    print("\n⚡ PUT THE HEADBAND ON YOUR FOREHEAD NOW!")
    print("   (Skin contact required for EEG streaming)\n")

    devices = await BleakScanner.discover(timeout=10.0)
    muse = next((d for d in devices if d.name and "MuseS" in d.name), None)

    if not muse:
        print("Muse not found!")
        return

    print(f"Found: {muse.name}")

    async with BleakClient(muse.address) as client:
        print(f"Connected!\n")

        await client.start_notify(CHAR_CONTROL, handle_control)
        await client.start_notify(CHAR_DATA_1, handle_data)
        await client.start_notify(CHAR_DATA_3, handle_data)

        # Get device info
        print("Getting device info...")
        await client.write_gatt_char(CHAR_CONTROL, make_cmd("v1\n"), response=False)
        await asyncio.sleep(0.5)

        # Get status (battery, etc)
        print("Getting status...")
        await client.write_gatt_char(CHAR_CONTROL, make_cmd("s\n"), response=False)
        await asyncio.sleep(0.5)

        # Try preset 21
        print("\nSetting preset 21...")
        await client.write_gatt_char(CHAR_CONTROL, make_cmd("p21\n"), response=False)
        await asyncio.sleep(0.3)

        # Try starting repeatedly until it works
        print("\nAttempting to start streaming (keep headband on forehead)...")
        attempts = 0
        max_attempts = 30

        while attempts < max_attempts and not streaming:
            attempts += 1
            print(f"\nAttempt {attempts}/{max_attempts}...")

            # Send start command
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("d\n"), response=False)
            await asyncio.sleep(1.5)

            if streaming:
                break

            # Send keep-alive
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("k\n"), response=False)
            await asyncio.sleep(0.5)

        if streaming:
            print("\n" + "=" * 60)
            print("STREAMING! Capturing for 30 seconds...")
            print("=" * 60)

            await asyncio.sleep(30)

            # Stop
            await client.write_gatt_char(CHAR_CONTROL, make_cmd("h\n"), response=False)
            print(f"\n\nTotal packets received: {data_count}")
        else:
            print("\n❌ Could not start streaming.")
            print("   Make sure:")
            print("   1. Headband is firmly on your forehead")
            print("   2. Sensors are touching skin")
            print("   3. Not connected to phone app")

if __name__ == "__main__":
    asyncio.run(main())
