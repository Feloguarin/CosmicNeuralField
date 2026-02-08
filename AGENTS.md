# CosmicNeuralField Handoff

Last updated: 2026-02-07

## Project Goal
Real-time BCI tool: EEG-driven visualization + evidence-based neurofeedback training from Muse S headband.

## Architecture
```
main.py                    # CLI entry point, orchestrates all components
hardware/
  muse_backend.py          # BLE connection to Muse S via brainflow
  demo_backend.py          # Synthetic EEG for testing without hardware
processing/
  filter_pipeline.py       # Bandpass (1-45 Hz) + notch (50/60 Hz) filters
  artifact_detector.py     # Per-channel artifact rejection (flatline, spike, amplitude)
  calibration.py           # Baseline FSM (15-45s, median/MAD estimation)
  metrics_engine.py        # Band power, focus/calm scores, spectrum, waveforms
server/
  websocket_server.py      # WS broadcast to visualizer
visualization/
  visualizer.html          # Single-file WebGL visualization + neurofeedback training
tests/                     # 30 pytest tests (artifacts, calibration, metrics, pipeline)
```

## Current Status
- BLE + WebSocket streaming stable (~39 Hz effective).
- Modular architecture with full test coverage (30 tests passing).
- Signal quality moderate (SQ 0.32-0.58, Art 1-3 typical).
- **Neurofeedback training system fully implemented** (see below).

## Neurofeedback Training System (NEW)

### What It Does
Complete client-side neurofeedback training mode in `visualizer.html`. Three evidence-based protocols with threshold-based training, audio/visual feedback, and session tracking. Zero backend changes required.

### Protocols
| Protocol | Band | Direction | Duration | Use Case |
|----------|------|-----------|----------|----------|
| SMR Enhance | 12-15 Hz | Increase | 20 min | Calm attention + sleep (Sterman, d=0.8-1.0) |
| Alpha Boost | 8-13 Hz | Increase | 15 min | Anxiety/stress relief (Kamiya, 40-60% reduction) |
| Focus Ratio | Theta/Beta | Decrease | 20 min | ADHD/executive function (Monastra, d=0.6-0.8) |

### User Flow
1. **T key** → protocol selection overlay (frosted glass, 3 cards)
2. **Click protocol** → 60s baseline collection (personalized threshold at 60th/40th percentile)
3. **Training** → minimal HUD (timer, zone %, sparkline, zone dot with streak ring)
4. **In zone** → orb glows warm gold, 220 Hz tone plays, harmonics at 10s/30s streaks
5. **Session ends** → summary (time in zone, streaks, metric improvement, full graph)
6. **ESC** cancels at any point, **M** mutes audio, **Up/Down** adjust volume

### Technical Implementation
- **Shader:** `uInZone` and `uTrainIntensity` uniforms blend warm gold `vec3(0.95, 0.88, 0.65)`, bloom +0.3
- **Audio:** Web Audio API, 3 sine oscillators (220/330/440 Hz), lowpass filter, smooth gain ramps
- **Threshold:** Percentile-based with 15% std hysteresis band, adaptive 70/30 blend every 60s
- **State machine:** IDLE → SELECTING → BASELINE → TRAINING → COMPLETE
- **Metrics:** SMR via trapezoidal integration of spectrum, Alpha from bands.alpha, TBR from theta/beta ratio

### Keyboard Controls
| Key | Action |
|-----|--------|
| T | Toggle training mode |
| ESC | Cancel/close training |
| M | Mute/unmute audio |
| Up/Down | Adjust volume |
| F | Fullscreen |
| H | Toggle HUD (disabled during training) |
| W | Toggle waveforms (disabled during training) |
| S | Toggle spectrum (disabled during training) |

## Running
```bash
# With Muse headband
python main.py

# Demo mode (no hardware)
python main.py --backend demo

# Tests
pytest tests/ -v
```

## Known Open Issues
- Metrics fluctuate with contact quality; headset fit remains dominant factor.
- SQ still dips and Art rises to 2-3 often.
- Focus/calm improved but not yet production-grade for strict realtime interpretation.

## Resume Checklist
1. Run one visualizer tab only (avoid duplicate WS clients).
2. Start: `python main.py --backend demo` (or without `--backend demo` for real hardware).
3. Press T in the browser to start neurofeedback training.
4. For signal tuning: capture status lines around calibration, tune artifact thresholds.
5. Consider adding session persistence (localStorage or export to JSON).
