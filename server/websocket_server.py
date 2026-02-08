"""WebSocketServer: handles client connections and broadcasts EEG data."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import asdict
from typing import Optional, Set

from config import ServerConfig
from processing.metrics import MetricsSnapshot

logger = logging.getLogger(__name__)

try:
    import websockets
    try:
        from websockets.asyncio.server import serve as ws_serve
    except (ImportError, ModuleNotFoundError):
        ws_serve = websockets.serve
except ImportError:
    logger.error("Missing dependency: pip install websockets")
    raise

try:
    from pythonosc import udp_client
    HAS_OSC = True
except ImportError:
    HAS_OSC = False


class WebSocketServer:
    """WebSocket server that broadcasts EEG metrics to browser clients."""

    def __init__(self, config: ServerConfig) -> None:
        self._config = config
        self._clients: Set = set()
        self._latest_snapshot: Optional[MetricsSnapshot] = None
        self._data_mode: str = "live"
        self._shutdown = asyncio.Event()
        self._server = None

        # OSC
        self._osc = None
        if config.osc_enabled and HAS_OSC:
            self._osc = udp_client.SimpleUDPClient(config.osc_ip, config.osc_port)

    @property
    def client_count(self) -> int:
        return len(self._clients)

    @property
    def data_mode(self) -> str:
        return self._data_mode

    @data_mode.setter
    def data_mode(self, mode: str) -> None:
        self._data_mode = mode

    def update_data(self, snapshot: MetricsSnapshot) -> None:
        """Store the latest metrics snapshot for the next broadcast cycle."""
        self._latest_snapshot = snapshot

    def send_osc(self, path: str, data: list) -> None:
        """Forward data via OSC if enabled."""
        if self._osc:
            self._osc.send_message(path, data)

    async def start(self) -> None:
        """Start the WebSocket server."""
        self._server = await ws_serve(
            self._ws_handler, "localhost", self._config.ws_port,
        )
        logger.info("WebSocket server listening on port %d", self._config.ws_port)

    async def stop(self) -> None:
        """Stop the WebSocket server."""
        self._shutdown.set()
        if self._server:
            self._server.close()

    async def broadcast_state(self, state: str, **kwargs) -> None:
        """Broadcast a connection status message to all clients."""
        msg = {"type": "status", "state": state}
        msg.update(kwargs)
        await self._send_to_clients(msg)

    async def broadcast_loop(self) -> None:
        """Broadcast latest brain data to all clients at configured FPS."""
        last_cal_broadcast = 0.0
        was_calibrating = True

        while not self._shutdown.is_set():
            if self._latest_snapshot and self._clients:
                snap = self._latest_snapshot
                msg = {
                    "type": "eeg",
                    "bands": snap.bands,
                    "raw": snap.raw,
                    "focus": snap.focus,
                    "calm": snap.calm,
                    "calibrating": snap.calibrating,
                    "calibration_progress": snap.calibration_progress,
                    "artifact_channels": snap.artifact_channels,
                    "signal_quality": snap.signal_quality,
                    "mode": self._data_mode,
                }
                if snap.waveforms is not None:
                    msg["waveforms"] = snap.waveforms
                if snap.spectrum is not None:
                    msg["spectrum"] = snap.spectrum
                await self._send_to_clients(msg)

            # Calibration status updates every ~0.5s
            now = time.time()
            if self._latest_snapshot and self._latest_snapshot.calibrating:
                if now - last_cal_broadcast >= 0.5:
                    last_cal_broadcast = now
                    await self.broadcast_state(
                        "calibrating",
                        calibration_progress=round(
                            self._latest_snapshot.calibration_progress, 2
                        ),
                    )

            # Transition from calibrating to streaming
            if self._latest_snapshot:
                currently_calibrating = self._latest_snapshot.calibrating
                if was_calibrating and not currently_calibrating:
                    await self.broadcast_state("streaming")
                was_calibrating = currently_calibrating

            await asyncio.sleep(self._config.broadcast_interval)

    # -- Internal ------------------------------------------------------------

    async def _ws_handler(self, websocket) -> None:
        """Handle a single WebSocket client connection."""
        self._clients.add(websocket)
        remote = websocket.remote_address
        logger.info("WebSocket client connected: %s", remote)

        # Send current state to newly connected client
        try:
            if self._latest_snapshot:
                if self._latest_snapshot.calibrating:
                    await websocket.send(json.dumps({
                        "type": "status",
                        "state": "calibrating",
                        "calibration_progress": round(
                            self._latest_snapshot.calibration_progress, 2
                        ),
                    }))
                else:
                    await websocket.send(json.dumps({"type": "status", "state": "streaming"}))

            if self._data_mode == "demo":
                await websocket.send(json.dumps({"type": "status", "state": "demo"}))
        except Exception:
            pass

        try:
            async for message in websocket:
                pass  # no client messages expected
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            self._clients.discard(websocket)
            logger.info("WebSocket client disconnected: %s", remote)

    async def _send_to_clients(self, msg_dict: dict) -> None:
        """Send a JSON message to all connected clients."""
        if not self._clients:
            return
        msg = json.dumps(msg_dict)
        dead: Set = set()
        for ws in self._clients.copy():
            try:
                await ws.send(msg)
            except Exception:
                dead.add(ws)
        self._clients -= dead
