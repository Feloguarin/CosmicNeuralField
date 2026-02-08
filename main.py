#!/usr/bin/env python3
"""CosmicNeuralField — CLI entry point and Application orchestrator.

Runs 3 concurrent async tasks:
  1. Ingestion loop: reads EEGChunks from the hardware backend
  2. Processing loop: computes metrics at ~30fps
  3. Broadcast loop: sends data to browser clients via WebSocket
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
import time
import webbrowser

from config import (
    AppConfig,
    BackendType,
    BoardPreset,
    CalibrationConfig,
    HardwareConfig,
    ProcessingConfig,
    ServerConfig,
)
from hardware.base import HardwareBackend, EEGChunk
from processing.metrics import MetricsEngine
from server.websocket_server import WebSocketServer

logger = logging.getLogger("cosmicneuralfield")


# ---------------------------------------------------------------------------
# Backend factory
# ---------------------------------------------------------------------------

def create_backend(config: HardwareConfig) -> HardwareBackend:
    """Instantiate the appropriate hardware backend from config."""
    if config.backend == BackendType.BRAINFLOW:
        from hardware.brainflow_backend import BrainFlowBackend
        return BrainFlowBackend(config)
    elif config.backend == BackendType.CUSTOM_BLE:
        from hardware.custom_ble_backend import CustomBLEBackend
        return CustomBLEBackend(config)
    else:
        from hardware.demo_backend import DemoBackend
        return DemoBackend(config)


# ---------------------------------------------------------------------------
# Application orchestrator
# ---------------------------------------------------------------------------

class Application:
    """Orchestrates hardware, processing, and server components."""

    def __init__(self, config: AppConfig) -> None:
        self._config = config
        self._backend = create_backend(config.hardware)
        self._engine = MetricsEngine(
            config.processing, config.calibration, config.hardware.channel_map,
        )
        self._server = WebSocketServer(config.server)
        self._shutdown: asyncio.Event | None = None
        self._process_queue: asyncio.Queue | None = None

        # Stats
        self._packet_count = 0
        self._sample_count = 0
        self._start_time: float = 0.0
        self._last_status_time: float = 0.0

    async def run(self) -> None:
        """Main entry point — start server, connect backend, run loops."""
        # Create loop-bound primitives inside the running loop (Python 3.9 compat)
        self._shutdown = asyncio.Event()
        self._process_queue = asyncio.Queue(maxsize=256)

        # Install signal handlers
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, self._shutdown.set)

        # Start WebSocket server
        await self._server.start()

        # Open browser
        if self._config.open_browser:
            self._open_visualizer()

        # Configure + connect backend (with fallback to demo)
        backend = self._backend
        try:
            await backend.configure()
            await backend.connect()
            if self._config.hardware.backend != BackendType.DEMO:
                self._server.data_mode = "live"
                await self._server.broadcast_state("streaming")
        except Exception as exc:
            if self._config.hardware.backend == BackendType.DEMO:
                raise  # demo shouldn't fail
            logger.warning("Hardware connection failed: %s", exc)
            logger.info("Falling back to DEMO MODE...")
            from hardware.demo_backend import DemoBackend
            backend = DemoBackend(self._config.hardware)
            await backend.configure()
            await backend.connect()
            self._server.data_mode = "demo"
            await self._server.broadcast_state("demo")

        # Run 3 concurrent tasks
        self._start_time = time.time()
        tasks = [
            asyncio.create_task(self._ingestion_loop(backend), name="ingestion"),
            asyncio.create_task(self._processing_loop(), name="processing"),
            asyncio.create_task(self._server.broadcast_loop(), name="broadcast"),
        ]

        # Wait for shutdown or duration timeout
        try:
            duration_task = asyncio.create_task(self._duration_watchdog())
            done, pending = await asyncio.wait(
                [*tasks, duration_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            self._shutdown.set()
        except asyncio.CancelledError:
            self._shutdown.set()
        finally:
            # Clean shutdown
            for t in tasks:
                t.cancel()
            await backend.disconnect()
            await self._server.broadcast_state("shutdown")
            await self._server.stop()

            elapsed = time.time() - self._start_time
            logger.info(
                "Session complete: %.0fs | %d packets | %d samples",
                elapsed, self._packet_count, self._sample_count,
            )

    # -- Concurrent loops ----------------------------------------------------

    async def _ingestion_loop(self, backend: HardwareBackend) -> None:
        """Read EEGChunks from backend and push to processing queue."""
        try:
            async for chunk in backend.stream():
                if self._shutdown.is_set():
                    break

                self._engine.add_chunk(chunk)
                self._packet_count += 1
                self._sample_count += chunk.samples.shape[0]

                # Forward to OSC if enabled
                self._server.send_osc("/muse/eeg", chunk.samples[0, :4].tolist())

                # Signal processing loop
                try:
                    self._process_queue.put_nowait(True)
                except asyncio.QueueFull:
                    pass
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            logger.error("Ingestion error: %s", exc)
            self._shutdown.set()

    async def _processing_loop(self) -> None:
        """Consume queue and run compute() throttled at broadcast FPS."""
        interval = self._config.server.broadcast_interval
        last_compute = 0.0

        while not self._shutdown.is_set():
            try:
                await asyncio.wait_for(self._process_queue.get(), timeout=0.5)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                if self._shutdown.is_set():
                    break
                continue

            # Drain additional queued signals
            while not self._process_queue.empty():
                try:
                    self._process_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break

            now = time.time()
            if now - last_compute >= interval:
                last_compute = now
                snapshot = self._engine.compute()
                self._server.update_data(snapshot)

            # Status logging
            if now - self._last_status_time > self._config.server.status_log_interval:
                self._last_status_time = now
                elapsed = now - self._start_time
                rate = self._sample_count / elapsed if elapsed > 0 else 0
                logger.info(
                    "Packets: %5d | Samples: %6d | %.0f Hz | WS: %d | SQ: %.2f",
                    self._packet_count,
                    self._sample_count,
                    rate,
                    self._server.client_count,
                    snapshot.signal_quality if snapshot else 0.0,
                )

    async def _duration_watchdog(self) -> None:
        """Wait for the configured duration, then trigger shutdown."""
        try:
            await asyncio.wait_for(
                self._shutdown.wait(), timeout=self._config.duration,
            )
        except asyncio.TimeoutError:
            logger.info("Duration reached (%.0fs), shutting down...", self._config.duration)
            self._shutdown.set()

    # -- Helpers -------------------------------------------------------------

    def _open_visualizer(self) -> None:
        html_path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)),
            "visualization", "visualizer.html",
        )
        if os.path.exists(html_path):
            file_url = f"file://{html_path}"
            logger.info("Opening visualizer: %s", file_url)
            webbrowser.open(file_url)
        else:
            logger.warning("visualizer.html not found at %s", html_path)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> AppConfig:
    parser = argparse.ArgumentParser(
        description="CosmicNeuralField — Real-time EEG visualization",
    )
    parser.add_argument(
        "--backend", type=str, default="demo",
        choices=[b.value for b in BackendType],
        help="Hardware backend (default: demo)",
    )
    parser.add_argument(
        "--board", type=str, default="muse_s",
        choices=[b.value for b in BoardPreset],
        help="Board preset for brainflow backend (default: muse_s)",
    )
    parser.add_argument("--serial-port", type=str, default="", help="Serial port for BrainFlow")
    parser.add_argument("--notch", type=float, default=60.0, help="Notch filter frequency (50 or 60 Hz)")
    parser.add_argument("--ws-port", type=int, default=8765, help="WebSocket port (default: 8765)")
    parser.add_argument("--duration", type=float, default=600.0, help="Stream duration in seconds")
    parser.add_argument("--osc", action="store_true", help="Enable OSC forwarding to MuseLab")
    parser.add_argument("--osc-port", type=int, default=7000, help="OSC port (default: 7000)")
    parser.add_argument("--no-browser", action="store_true", help="Don't open browser automatically")
    parser.add_argument("--verbose", action="store_true", help="Enable debug logging")

    args = parser.parse_args()

    return AppConfig(
        hardware=HardwareConfig(
            backend=BackendType(args.backend),
            board=BoardPreset(args.board),
            serial_port=args.serial_port,
        ),
        processing=ProcessingConfig(
            notch_freq=args.notch,
        ),
        calibration=CalibrationConfig(),
        server=ServerConfig(
            ws_port=args.ws_port,
            osc_enabled=args.osc,
            osc_port=args.osc_port,
        ),
        duration=args.duration,
        open_browser=not args.no_browser,
    )


def main() -> None:
    config = parse_args()

    logging.basicConfig(
        level=logging.DEBUG if "--verbose" in sys.argv else logging.INFO,
        format="  %(levelname)s  %(message)s",
    )

    logger.info("CosmicNeuralField starting...")
    logger.info("Backend: %s | Board: %s | WS port: %d",
                config.hardware.backend.value,
                config.hardware.board.value,
                config.server.ws_port)
    logger.info("Duration: %.0fs | Notch: %.0f Hz", config.duration, config.processing.notch_freq)
    logger.info("Press Ctrl+C to stop")

    app = Application(config)

    try:
        asyncio.run(app.run())
    except KeyboardInterrupt:
        logger.info("Stopped by user")


if __name__ == "__main__":
    main()
