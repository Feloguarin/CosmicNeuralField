#!/usr/bin/env python3
"""
Muse S Athena JSON Command Explorer
Tries JSON-based commands for the newer protocol.
"""

import asyncio
import json
from bleak import BleakClient, BleakScanner

CHAR_CONTROL = "273e0001-4c4d-454d-96be-f03bac821358"
CHAR_DATA_1 = "273e0013-4c4d-454d-96be-f03bac821358"
CHAR_INDICATE = "273e0014-4c4d-454d-96be-f03bac821358"
CHAR_DATA_3 = "273e0015-4c4d-454d-96be-f03bac821358"

data_packets = []

def make_cmd(text):
    """Create Muse command from text string."""
    encoded = text.encode('utf-8')
    return bytes([len(encoded)]) + encoded

def handle_control(sender, data):
    """Handle control channel."""
    try:
        text = data[1:].decode('utf-8', errors='ignore').rstrip('\x00')
        if text.strip():
            print(f"CTRL: {text}")
    except:
        print(f"CTRL raw: {data.hex()}")

def handle_indicate(sender, data):
    """Handle indicate channel."""
    print(f"INDICATE: {data.hex()} | {data}")

def handle_data_1(sender, data):
    """Handle data channel 1."""
    data_packets.append(("d1", data))
    if len(data_packets) <= 10:
        # Try to identify the packet type from first bytes
        print(f"DATA1 [{len(data):3d}]: {data[:30].hex()}...")

def handle_data_3(sender, data):
    """Handle data channel 3."""
    data_packets.append(("d3", data))
    if len(data_packets) <= 10:
        print(f"DATA3 [{len(data):3d}]: {data[:30].hex()}...")

async def send_and_wait(client, cmd_text, wait=0.5):
    """Send command and wait for response."""
    print(f"\n>>> Sending: {repr(cmd_text)}")
    cmd = make_cmd(cmd_text)
    await client.write_gatt_char(CHAR_CONTROL, cmd, response=False)
    await asyncio.sleep(wait)

async def main():
    print("Muse S Athena JSON Command Explorer")
    print("=" * 60)

    devices = await BleakScanner.discover(timeout=10.0)
    muse = next((d for d in devices if d.name and "MuseS" in d.name), None)

    if not muse:
        print("Muse not found!")
        return

    print(f"Found: {muse.name}")

    async with BleakClient(muse.address) as client:
        print(f"Connected: {client.is_connected}\n")

        # Subscribe to all characteristics
        await client.start_notify(CHAR_CONTROL, handle_control)
        await client.start_notify(CHAR_DATA_1, handle_data_1)
        await client.start_notify(CHAR_DATA_3, handle_data_3)

        # Try to subscribe to indications on 0014
        try:
            await client.start_notify(CHAR_INDICATE, handle_indicate)
            print("Subscribed to indicate characteristic")
        except Exception as e:
            print(f"Could not subscribe to indicate: {e}")

        # First, get version info
        await send_and_wait(client, "v1\n", 1.0)

        # Try preset 21 (it returned rc:0 before)
        print("\n" + "=" * 60)
        print("Testing preset 21 with longer capture...")
        print("=" * 60)

        await send_and_wait(client, "p21\n", 0.5)
        await send_and_wait(client, "d\n", 3.0)  # Longer wait
        await send_and_wait(client, "h\n", 0.3)

        print(f"\nPackets received: {len(data_packets)}")

        # Try other potential commands
        print("\n" + "=" * 60)
        print("Trying alternative commands...")
        print("=" * 60)

        # Try resume command
        await send_and_wait(client, "r\n", 2.0)
        await send_and_wait(client, "h\n", 0.3)
        print(f"After 'r': {len(data_packets)} packets")

        # Try 'g' command (get?)
        await send_and_wait(client, "g\n", 1.0)

        # Try 'c' command (config?)
        await send_and_wait(client, "c\n", 1.0)

        # Try JSON-style commands
        print("\n" + "=" * 60)
        print("Trying JSON commands...")
        print("=" * 60)

        json_cmds = [
            '{"cmd":"start"}\n',
            '{"cmd":"stream"}\n',
            '{"cmd":"eeg"}\n',
            '{"action":"start"}\n',
            '{"mode":"eeg"}\n',
        ]

        for jcmd in json_cmds:
            data_packets.clear()
            await send_and_wait(client, jcmd, 1.5)
            if data_packets:
                print(f"  ✓ '{jcmd.strip()}' produced {len(data_packets)} packets!")

        # Try writing to the indicate characteristic
        print("\n" + "=" * 60)
        print("Trying write to indicate characteristic...")
        print("=" * 60)

        try:
            cmd = make_cmd("d\n")
            await client.write_gatt_char(CHAR_INDICATE, cmd, response=True)
            print("Wrote to indicate characteristic")
            await asyncio.sleep(2.0)
            print(f"Packets after indicate write: {len(data_packets)}")
        except Exception as e:
            print(f"Write to indicate failed: {e}")

        # Final summary
        print("\n" + "=" * 60)
        print(f"Total data packets captured: {len(data_packets)}")
        if data_packets:
            print("\nSample packets:")
            for i, (ch, pkt) in enumerate(data_packets[:5]):
                print(f"  {ch}: {pkt.hex()}")
        print("=" * 60)

if __name__ == "__main__":
    asyncio.run(main())
