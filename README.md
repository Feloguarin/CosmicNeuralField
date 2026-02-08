# Cosmic Neural Field

Real-time EEG visualization system with a cosmic WebGL shader driven by brainwave data. Supports **Muse S Athena**, **OpenBCI Cyton/Ganglion** (via BrainFlow), and a built-in demo mode.

## Quick Start

```bash
# Install dependencies
pip install -r requirements.txt

# Run in demo mode (no hardware needed)
python main.py --backend demo

# Run with BrainFlow + Muse S
python main.py --backend brainflow --board muse_s

# Run with custom BLE (reverse-engineered Muse protocol)
python main.py --backend custom_ble
```

The visualizer opens automatically at `file://...visualization/visualizer.html` and connects via WebSocket on port 8765.

## Architecture

```
Hardware Backend          MetricsEngine              WebSocketServer         Browser
  stream()  ──EEGChunk──>  add_chunk()
                            compute() @ 30fps
                              FilterPipeline.apply()
                              PSDComputer.compute()
                              ArtifactDetector.detect()
                              focus/calm metrics
                              CalibrationFSM.update()
                              adaptive scoring + EMA
                            ──MetricsSnapshot──>  update_data()
                                                  broadcast_loop() @ 30fps
                                                  ──JSON──> WebSocket ──> visualizer.html
                                                                            smoothBrain() EMA
                                                                            WebGL render
                                                                            HUD update
```

### Project Structure

```
CosmicNeuralField/
  main.py                    # CLI entry point + Application orchestrator
  config.py                  # All tunable constants as dataclasses
  hardware/
    base.py                  # ABC: HardwareBackend + EEGChunk dataclass
    brainflow_backend.py     # BrainFlow adapter (Muse S, OpenBCI)
    custom_ble_backend.py    # Reverse-engineered Muse BLE protocol
    demo_backend.py          # Synthetic data generator
  processing/
    pipeline.py              # FilterPipeline: bandpass + notch
    psd.py                   # Welch PSD + band power integration
    artifacts.py             # Artifact detection + channel rejection
    calibration.py           # CalibrationFSM: baseline estimation
    metrics.py               # MetricsEngine: full pipeline orchestrator
  server/
    websocket_server.py      # WebSocket server + broadcast loop
    messages.py              # TypedDict message schemas
  visualization/
    visualizer.html          # WebGL cosmic viz + waveform/spectrum panels
  tests/                     # Unit tests
  legacy/                    # Old exploration scripts
```

## CLI Options

```
python main.py [OPTIONS]

  --backend {brainflow,custom_ble,demo}   Hardware backend (default: demo)
  --board {muse_s,cyton,ganglion}         Board preset for BrainFlow
  --serial-port PORT                      Serial port for BrainFlow
  --notch {50,60}                         Notch filter frequency (default: 60)
  --ws-port PORT                          WebSocket port (default: 8765)
  --duration SECONDS                      Stream duration (default: 600)
  --osc                                   Enable OSC forwarding to MuseLab
  --osc-port PORT                         OSC port (default: 7000)
  --no-browser                            Don't open browser automatically
  --verbose                               Debug logging
```

## Signal Processing Pipeline

1. **Bandpass filter**: Butterworth 4th order, 1-45 Hz
2. **Notch filter**: IIR notch at 50/60 Hz (Q=30)
3. **PSD**: Welch method (512 samples, 50% overlap, Hamming window)
4. **Band power**: Simpson integration over delta/theta/alpha/beta/gamma
5. **Artifact detection**: amplitude threshold, spike detection (p99), dynamic flatline
6. **Focus metric**: Pope engagement index — beta/(alpha+theta), frontal 60% + temporal 40%
7. **Calm metric**: composite — 50% alpha/beta ratio + 20% FAA + 30% theta gated by alpha
8. **Calibration**: 15s baseline via median/MAD, z-score normalization
9. **Adaptive scoring**: percentile-based normalization + quality-weighted EMA

## Visualization

The browser visualization includes:
- **Cosmic neural field**: WebGL shader driven by all 5 frequency bands + focus/calm
- **HUD**: Focus/calm percentages, band power bars, brain state label
- **Channel status**: Per-electrode quality indicators (green/yellow/red dots)
- **Waveform panel** (W key): Scrolling EEG traces per channel
- **Spectrum panel** (S key): PSD line chart with band shading

Keyboard shortcuts: **F** fullscreen, **H** toggle HUD, **W** toggle waveforms, **S** toggle spectrum

## Running Tests

```bash
python -m pytest tests/ -v
```

## Hardware Notes

### Muse S Athena (v7 BLE protocol)

The Muse S Athena uses a newer BLE protocol that existing libraries like `muselsl` don't support. The custom BLE backend handles the correct initialization sequence (`dc001` sent twice) discovered via reverse engineering.

### BrainFlow

BrainFlow provides a maintained, cross-platform interface supporting Muse S, OpenBCI Cyton, Ganglion, and many other boards. This is the recommended backend for production use.

## Troubleshooting

**"Muse not found"**: Close the Muse app on your phone (it blocks BLE). Make sure headband is powered on.

**"Not ready" errors**: Put the headband on your forehead. The custom BLE backend tries presets p1035, direct start, then p1041 as fallbacks.

**No scipy**: The system works without scipy using FFT fallback, but Welch PSD provides better spectral estimates.

## Credits

Protocol reverse engineering based on:
- [OpenMuse](https://github.com/DominiqueMakowski/OpenMuse)
- [amused-py](https://github.com/Amused-EEG/amused-py)
