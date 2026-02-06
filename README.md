# Muse S Athena → MuseLab Connector

Custom Python connector to stream EEG data from a **Muse S Athena** headset to **MuseLab** via OSC.

## Quick Start

```bash
# 1. Make sure Muse is NOT connected to your phone
# 2. Activate the conda environment
conda activate muse_env

# 3. Launch MuseLab
open /Applications/MuseLab.app

# 4. Run the connector
python athena_muselab.py
```

## How It Works

The Muse S Athena uses a newer BLE protocol (v7) that existing libraries like `muselsl` don't support. This connector:

1. Connects directly to the headset via BLE (using `bleak`)
2. Uses the correct initialization sequence (discovered via reverse engineering)
3. Parses EEG packets using 14-bit unpacking
4. Streams data to MuseLab via OSC on port 7000

### Critical: dc001 Must Be Sent Twice!

The key discovery from the [OpenMuse](https://github.com/DominiqueMakowski/OpenMuse) project is that the `dc001` start command must be sent **twice** to begin streaming - this wasn't documented anywhere.

## Files

| File | Description |
|------|-------------|
| `athena_muselab.py` | Main connector - streams to MuseLab |
| `athena_connector.py` | Earlier version with more debugging |
| `athena_explorer.py` | Protocol exploration tool |
| `athena_preset_finder.py` | Tests different preset commands |
| `OpenMuse/` | Cloned reference implementation |

## Protocol Details

### BLE Characteristics
- Control: `273e0001-4c4d-454d-96be-f03bac821358`
- Data 1: `273e0013-4c4d-454d-96be-f03bac821358`
- Data 3: `273e0015-4c4d-454d-96be-f03bac821358`

### Sensor TAGs
- `0x11`: EEG 4-channel (TP9, AF7, AF8, TP10)
- `0x12`: EEG 8-channel
- `0x47`: Accelerometer + Gyroscope
- `0x34/35/36`: PPG/Optics

### EEG Data Format
- 14-bit packed samples
- Scale: 1450.0 / 16383.0 µV
- 256 Hz sampling rate

## Troubleshooting

**"Muse not found"**
- Close the Muse app on your phone (it blocks BLE connection)
- Make sure headband is powered on

**"Not ready" errors**
- Put the headband on your forehead (skin contact may be required)
- Try preset `p1041` instead of `p1035`

## Credits

Protocol reverse engineering based on:
- [OpenMuse](https://github.com/DominiqueMakowski/OpenMuse)
- [amused-py](https://github.com/Amused-EEG/amused-py)
