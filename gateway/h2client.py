"""Cleartext HTTP/2 client connection used by the gateway.

One instance == one TCP connection to one receiver. All concurrent uploads
are multiplexed over it as h2 streams. The owning GatewayCore is notified
via callbacks: on_receipt / on_goaway / on_disconnect.
"""

from __future__ import annotations

import asyncio
import logging

import h2.config
import h2.connection
import h2.events
import h2.exceptions
from h2.connection import ConnectionState

log = logging.getLogger("gateway.h2client")

FRAME_HEADER_LEN = 9


class H2ClientConnection:
    def __init__(self, core, endpoint_name: str, host: str, port: int,
                 endpoint_index: int, is_final_endpoint: bool):
        self.core = core
        self.endpoint_name = endpoint_name
        self.host = host
        self.port = port
        self.endpoint_index = endpoint_index
        self.is_final_endpoint = is_final_endpoint

        self.conn: h2.connection.H2Connection | None = None
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.streams: dict[int, object] = {}  # stream_id -> PackageRecord
        self.draining = False      # GOAWAY received: no new streams
        self.closed = False
        self.goaway_last: int | None = None

        self._lock = asyncio.Lock()          # guards the h2 state machine
        self._window_event = asyncio.Event() # set on WINDOW_UPDATE / settings
        self._reader_task: asyncio.Task | None = None
        self._inbuf = bytearray()            # raw bytes not yet fed to h2

    # ------------------------------------------------------------ lifecycle
    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(
            self.host, self.port)
        config = h2.config.H2Configuration(client_side=True,
                                           header_encoding="utf-8")
        self.conn = h2.connection.H2Connection(config=config)
        self.conn.initiate_connection()
        self.writer.write(self.conn.data_to_send())
        await self.writer.drain()
        self._reader_task = asyncio.create_task(self._read_loop())
        log.info("connected to %s (%s:%d)", self.endpoint_name,
                 self.host, self.port)

    @property
    def usable(self) -> bool:
        return not self.closed and not self.draining

    def describe(self) -> dict:
        return {
            "endpoint": self.endpoint_name,
            "draining": self.draining,
            "closed": self.closed,
            "goaway_last_stream_id": self.goaway_last,
            "open_streams": sorted(self.streams),
        }

    # -------------------------------------------------------------- sending
    async def send_package(self, rec) -> int:
        """Send one package as a new stream; returns the stream id."""
        if self.closed or self.draining:
            raise RuntimeError(f"connection to {self.endpoint_name} unusable")
        body = rec.body
        async with self._lock:
            sid = self.conn.get_next_available_stream_id()
            headers = [
                (":method", "POST"),
                (":scheme", "http"),
                (":path", "/archive"),
                (":authority", f"{self.host}:{self.port}"),
                ("x-doc-id", rec.doc_id),
                ("content-length", str(len(body))),
            ]
            self.conn.send_headers(sid, headers, end_stream=(len(body) == 0))
            self.writer.write(self.conn.data_to_send())
            self.streams[sid] = rec
        rec.stream_id = sid
        rec.conn = self

        offset = 0
        while offset < len(body):
            sent = False
            async with self._lock:
                window = min(self.conn.local_flow_control_window(sid),
                             self.conn.max_outbound_frame_size)
                if window > 0:
                    chunk = body[offset:offset + window]
                    offset += len(chunk)
                    self.conn.send_data(sid, chunk,
                                        end_stream=(offset == len(body)))
                    self.writer.write(self.conn.data_to_send())
                    sent = True
                else:
                    # Clear under the lock: the reader sets the event under
                    # the same lock, so no wakeup can be missed.
                    self._window_event.clear()
            if not sent:
                await self._window_event.wait()
        await self.writer.drain()
        return sid

    # ------------------------------------------------------------- reading
    def _take_frame(self) -> bytes | None:
        """Split one complete h2 frame off the receive buffer (or None)."""
        if len(self._inbuf) < FRAME_HEADER_LEN:
            return None
        length = (self._inbuf[0] << 16) | (self._inbuf[1] << 8) | self._inbuf[2]
        total = FRAME_HEADER_LEN + length
        if len(self._inbuf) < total:
            return None
        frame = bytes(self._inbuf[:total])
        del self._inbuf[:total]
        return frame

    async def _process_frame(self, frame: bytes):
        """Feed exactly one frame to h2 and act on its events in wire order.

        Processing one frame at a time is what makes a GOAWAY and receipts
        that arrive in the same TCP read behave exactly like the same frames
        arriving in separate reads: the GOAWAY takes effect as soon as its
        frame is complete (without waiting for later receipts), and frames
        that follow it on the wire are still delivered to the old streams.
        h2 moves the connection to CLOSED on RECV_GOAWAY and would reject
        those later frames, so rewind the connection state right after the
        GOAWAY event; `self.draining` already blocks new streams.
        """
        actions = []  # (kind, stream_or_last_id, payload), in event order
        async with self._lock:
            events = self.conn.receive_data(frame)
            for event in events:
                if isinstance(event, h2.events.ResponseReceived):
                    pass  # status headers; body carries the receipt
                elif isinstance(event, h2.events.DataReceived):
                    self.conn.acknowledge_received_data(
                        event.flow_controlled_length, event.stream_id)
                    rec = self.streams.get(event.stream_id)
                    if rec is not None:
                        rec.receipt_buf.extend(event.data)
                elif isinstance(event, h2.events.StreamEnded):
                    rec = self.streams.get(event.stream_id)
                    if rec is not None:
                        actions.append(
                            ("receipt", event.stream_id,
                             bytes(rec.receipt_buf)))
                elif isinstance(event, h2.events.StreamReset):
                    rec = self.streams.get(event.stream_id)
                    if rec is not None:
                        actions.append(("receipt", event.stream_id, None))
                elif isinstance(event, h2.events.ConnectionTerminated):
                    actions.append(("goaway", event.last_stream_id, None))
                    self.conn.state_machine.state = ConnectionState.CLIENT_OPEN
                elif isinstance(event, (h2.events.WindowUpdated,
                                        h2.events.RemoteSettingsChanged)):
                    self._window_event.set()
            # Flush before the next frame, so the GOAWAY (which clears h2's
            # outbound buffer) cannot drop acknowledgements queued before it.
            out = self.conn.data_to_send()
            if out:
                self.writer.write(out)
        # Dispatch outside the h2 lock, preserving wire order.
        for kind, sid, payload in actions:
            if kind == "goaway":
                self.core.on_goaway(self, sid)
            else:
                self.core.on_receipt(self, sid, payload)

    async def _read_loop(self):
        try:
            while True:
                data = await self.reader.read(65535)
                if not data:
                    break
                self._inbuf.extend(data)
                while True:
                    frame = self._take_frame()
                    if frame is None:
                        break
                    await self._process_frame(frame)
        except (ConnectionError, asyncio.IncompleteReadError,
                h2.exceptions.ProtocolError) as exc:
            log.info("connection to %s broke: %s", self.endpoint_name, exc)
        finally:
            # A GOAWAY frame that is still incomplete in `_inbuf` is never
            # processed: from the gateway's point of view this is a plain
            # disconnect, so on_disconnect resolves everything unreceipted.
            self.closed = True
            self.core.on_disconnect(self)

    async def close(self):
        try:
            if self.writer is not None:
                self.writer.close()
        except ConnectionError:
            pass
