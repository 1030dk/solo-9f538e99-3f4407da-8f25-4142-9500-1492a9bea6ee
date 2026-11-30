"""Archive receiver: cleartext HTTP/2 (h2c) archive server + HTTP/1.1 control app.

Data port (h2c, prior knowledge):
  POST /archive   headers: x-doc-id; body = payload. Archived on END_STREAM
                  (via a serial processing queue, optional per-item delay).
                  Receipt (200 JSON) is sent back on the same stream, unless
                  receipts are withheld by the drill control.

Control app (HTTP/1.1, separate port):
  POST /control/withhold   {"enabled": bool}   hold / stop holding receipts
  POST /control/release    {"count": int|null} flush withheld receipts
                           (all, or only the first `count`)
  POST /control/goaway     {"last_stream_id": int|null, "receipts": "none"|"all"|int}
        send GOAWAY once per live connection; default last_stream_id is the
        highest stream id fully processed on that connection so far. With
        `receipts` the GOAWAY frame and up to that many withheld receipts are
        written to the wire in a single write ("all" = every withheld
        receipt); any remaining receipts stay withheld for a later
        /control/release.
  POST /control/disconnect                     drop all connections abruptly
  POST /control/reset                          clear archives/drill state
  GET  /stats                                  per-package count + sha256
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
from dataclasses import dataclass, field

import h2.config
import h2.connection
import h2.events
import h2.exceptions
from hyperframe.frame import GoAwayFrame
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

log = logging.getLogger("receiver")


@dataclass(eq=False)
class ConnState:
    """Per-TCP-connection server state."""

    conn: h2.connection.H2Connection
    writer: asyncio.StreamWriter
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    streams: dict = field(default_factory=dict)  # stream_id -> {"id", "buf"}
    max_processed: int = 0
    goaway_last: int | None = None
    closed: bool = False

    def label(self) -> str:
        peer = self.writer.get_extra_info("peername")
        return str(peer)


class ArchiveReceiver:
    def __init__(self, name: str, process_delay_ms: int = 0):
        self.name = name
        self.process_delay = process_delay_ms / 1000.0
        self.archives: dict[str, dict] = {}  # doc_id -> {"count", "sha256": [...]}
        self.withhold = False
        self.pending_receipts: list[tuple[ConnState, int, bytes]] = []
        self.connections: set[ConnState] = set()
        self._queue: asyncio.Queue = asyncio.Queue()
        self._worker_task: asyncio.Task | None = None
        self.reset_generation = 0  # bumped by reset(): queued work is stale

    # ------------------------------------------------------------------ util
    def _record_archive(self, doc_id: str, body: bytes) -> dict:
        digest = hashlib.sha256(body).hexdigest()
        entry = self.archives.setdefault(doc_id, {"count": 0, "sha256": []})
        entry["count"] += 1
        entry["sha256"].append(digest)
        return {"count": entry["count"], "sha256": digest}

    # ------------------------------------------------------- processing queue
    def start_worker(self):
        if self._worker_task is None:
            self._worker_task = asyncio.create_task(self._worker())

    async def _worker(self):
        while True:
            item = await self._queue.get()
            if item is None:  # shutdown sentinel
                return
            state, stream_id, doc_id, body, generation = item
            if state.closed:
                continue
            # After GOAWAY, streams above last_stream_id are never processed:
            # the gateway is expected to retransmit them elsewhere.
            if state.goaway_last is not None and stream_id > state.goaway_last:
                log.info("[%s] drop stream %d (> goaway last %d)",
                         self.name, stream_id, state.goaway_last)
                continue
            if self.process_delay:
                await asyncio.sleep(self.process_delay)
            # Re-check after the delay: GOAWAY or reset may have arrived
            # while this item was waiting, in which case it must not be
            # archived here (the gateway is retransmitting it or has already
            # given up on it).
            if state.closed or generation != self.reset_generation:
                continue
            if state.goaway_last is not None and stream_id > state.goaway_last:
                log.info("[%s] drop stream %d (> goaway last %d)",
                         self.name, stream_id, state.goaway_last)
                continue
            # Archive and record the processed stream in one synchronous
            # step: a GOAWAY cannot interleave, so `max_processed` and the
            # archive ledger agree on which streams this connection handled.
            info = self._record_archive(doc_id, body)
            state.max_processed = max(state.max_processed, stream_id)
            receipt = json.dumps({
                "status": "archived",
                "id": doc_id,
                "receiver": self.name,
                "stream_id": stream_id,
                "count": info["count"],
                "sha256": info["sha256"],
            }).encode()
            if self.withhold:
                self.pending_receipts.append((state, stream_id, receipt))
                log.info("[%s] receipt withheld stream=%d id=%s",
                         self.name, stream_id, doc_id)
            else:
                await self._send_receipt(state, stream_id, receipt)

    async def _send_receipt(self, state: ConnState, stream_id: int, receipt: bytes):
        if state.closed:
            return
        try:
            async with state.lock:
                self._queue_receipt(state, stream_id, receipt)
                state.writer.write(state.conn.data_to_send())
                await state.writer.drain()
        except (ConnectionError, RuntimeError, h2.exceptions.H2Error) as exc:
            log.warning("[%s] receipt send failed stream=%d: %s",
                        self.name, stream_id, exc)

    @staticmethod
    def _queue_receipt(state: ConnState, stream_id: int, receipt: bytes):
        """Serialize a receipt into h2's outbound buffer (caller holds lock)."""
        state.conn.send_headers(stream_id, [
            (":status", "200"),
            ("content-type", "application/json"),
            ("content-length", str(len(receipt))),
        ], end_stream=False)
        state.conn.send_data(stream_id, receipt, end_stream=True)

    # ------------------------------------------------------------ h2c server
    async def handle_connection(self, reader: asyncio.StreamReader,
                                writer: asyncio.StreamWriter):
        config = h2.config.H2Configuration(client_side=False,
                                           header_encoding="utf-8")
        conn = h2.connection.H2Connection(config=config)
        state = ConnState(conn=conn, writer=writer)
        self.connections.add(state)
        conn.initiate_connection()
        writer.write(conn.data_to_send())
        await writer.drain()
        log.info("[%s] connection from %s", self.name, state.label())
        try:
            while True:
                data = await reader.read(65535)
                if not data:
                    break
                async with state.lock:
                    events = conn.receive_data(data)
                    for event in events:
                        self._on_event(state, event)
                    out = conn.data_to_send()
                    if out:
                        writer.write(out)
                        await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        except h2.exceptions.ProtocolError as exc:
            log.warning("[%s] protocol error from %s: %s",
                        self.name, state.label(), exc)
        finally:
            state.closed = True
            self.connections.discard(state)
            # Withheld receipts for this connection can never be delivered.
            self.pending_receipts = [p for p in self.pending_receipts
                                     if p[0] is not state]
            try:
                writer.close()
            except ConnectionError:
                pass
            log.info("[%s] connection closed %s", self.name, state.label())

    def _on_event(self, state: ConnState, event):
        sid = getattr(event, "stream_id", None)
        if isinstance(event, h2.events.RequestReceived):
            headers = dict(event.headers)
            state.streams[sid] = {"id": headers.get("x-doc-id", "?"),
                                  "path": headers.get(":path", ""),
                                  "buf": bytearray()}
        elif isinstance(event, h2.events.DataReceived):
            st = state.streams.get(sid)
            if st is not None:
                st["buf"].extend(event.data)
            state.conn.acknowledge_received_data(event.flow_controlled_length, sid)
        elif isinstance(event, h2.events.StreamEnded):
            st = state.streams.pop(sid, None)
            if st is None:
                return
            if st["path"] != "/archive":
                receipt = json.dumps({"error": "unknown path"}).encode()
                asyncio.create_task(self._send_error(state, sid, receipt))
                return
            self._queue.put_nowait(
                (state, sid, st["id"], bytes(st["buf"]), self.reset_generation))
        elif isinstance(event, h2.events.StreamReset):
            state.streams.pop(sid, None)

    async def _send_error(self, state: ConnState, stream_id: int, body: bytes):
        if state.closed:
            return
        async with state.lock:
            state.conn.send_headers(stream_id, [
                (":status", "404"), ("content-length", str(len(body)))],
                end_stream=False)
            state.conn.send_data(stream_id, body, end_stream=True)
            state.writer.write(state.conn.data_to_send())
            await state.writer.drain()

    # --------------------------------------------------------- drill controls
    async def set_withhold(self, enabled: bool):
        self.withhold = enabled

    async def release_receipts(self, count: int | None = None) -> int:
        """Flush withheld receipts: all, or only the first `count` in order."""
        if count is None:
            pending, self.pending_receipts = self.pending_receipts, []
        else:
            count = max(0, count)
            pending = self.pending_receipts[:count]
            keep = self.pending_receipts[count:]
            self.pending_receipts = keep
        delivered = 0
        for state, stream_id, receipt in pending:
            if not state.closed:
                await self._send_receipt(state, stream_id, receipt)
                delivered += 1
        return delivered

    def _take_receipts(self, state: ConnState, count: int | None,
                       last: int | None = None):
        """Remove withheld receipts of `state` (first `count`, or all).

        Only receipts for streams <= `last` are eligible: a GOAWAY promises
        the far side that streams above `last` were not processed here, so
        releasing such a receipt alongside it would contradict the frame.
        """
        mine = [p for p in self.pending_receipts
                if p[0] is state and (last is None or p[1] <= last)]
        take = mine if count is None else mine[:max(0, count)]
        self.pending_receipts = [p for p in self.pending_receipts
                                 if not any(p is t for t in take)]
        return take

    async def send_goaway(self, last_stream_id: int | None = None,
                          receipts: int | None = None) -> dict:
        """Send GOAWAY once per live connection.

        The frame is written directly (not via conn.close_connection()) so
        the h2 state machine stays usable: streams <= last_stream_id must
        still be able to finish and receive their (possibly withheld)
        receipts, and late frames from the client must not kill the conn.

        `receipts`: None = keep every receipt withheld (-1/"all" = release
        all, n = release the first n). Released receipts are written in the
        same single write as the GOAWAY frame, GOAWAY first, so the far side
        sees them back to back in one TCP read.
        """
        results = {}
        for state in list(self.connections):
            if state.closed or state.goaway_last is not None:
                continue  # only once per connection
            last = state.max_processed if last_stream_id is None else last_stream_id
            state.goaway_last = last
            take = [] if receipts is None else self._take_receipts(
                state, None if receipts < 0 else receipts, last)
            try:
                frame = GoAwayFrame(stream_id=0)
                frame.last_stream_id = last
                frame.error_code = 0
                async with state.lock:
                    # Bytes h2 already queued go first, then the GOAWAY, then
                    # the released receipts -- all in one write so their wire
                    # order is unambiguous.
                    out = state.conn.data_to_send()
                    for _, stream_id, receipt in take:
                        self._queue_receipt(state, stream_id, receipt)
                    out += frame.serialize() + state.conn.data_to_send()
                    state.writer.write(out)
                    await state.writer.drain()
                results[state.label()] = {"last_stream_id": last,
                                          "receipts": len(take)}
                log.info("[%s] GOAWAY sent last_stream_id=%d receipts=%d",
                         self.name, last, len(take))
            except (ConnectionError, RuntimeError, h2.exceptions.H2Error) as exc:
                log.warning("[%s] GOAWAY failed: %s", self.name, exc)
        return results

    async def disconnect_all(self) -> int:
        """Abruptly drop every live connection (simulates a crash)."""
        n = 0
        for state in list(self.connections):
            try:
                state.writer.transport.abort()  # RST, no clean shutdown
                n += 1
            except ConnectionError:
                pass
        return n

    async def reset(self):
        """Clear archives/drill state and drop live connections, so a repeat
        drill starts from a fresh connection with no GOAWAY/withhold state.

        Bumping `reset_generation` discards work still sitting in the
        processing queue: it belongs to the old drill and must not be
        archived into the new ledger.
        """
        self.archives.clear()
        self.pending_receipts.clear()
        self.withhold = False
        self.reset_generation += 1
        for state in list(self.connections):
            state.goaway_last = None
            try:
                state.writer.transport.abort()
            except (ConnectionError, RuntimeError):
                pass

    def stats(self) -> dict:
        return {
            "receiver": self.name,
            "withhold": self.withhold,
            "withheld_receipts": len(self.pending_receipts),
            "connections": len(self.connections),
            "max_processed_stream": max(
                (s.max_processed for s in self.connections), default=0),
            "packages": self.archives,
        }


# --------------------------------------------------------------- control app
class WithholdIn(BaseModel):
    enabled: bool


class GoawayIn(BaseModel):
    last_stream_id: int | None = None
    # None/"none": keep all receipts withheld; "all"/-1: release all; n>=0:
    # release the first n withheld receipts together with the GOAWAY.
    receipts: int | str | None = None


class ReleaseIn(BaseModel):
    count: int | None = None


def _receipt_count(value: int | str | None) -> int | None:
    """Map the control payload to send_goaway's `receipts` argument."""
    if value is None or value == "none":
        return None
    if value == "all" or value == -1:
        return -1
    if isinstance(value, int) and value >= 0:
        return value
    raise ValueError("receipts must be 'none', 'all' or a non-negative int")


def make_control_app(receiver: ArchiveReceiver) -> FastAPI:
    app = FastAPI(title=f"control:{receiver.name}", docs_url=None,
                  redoc_url=None)

    @app.post("/control/withhold")
    async def withhold(body: WithholdIn):
        await receiver.set_withhold(body.enabled)
        return {"withhold": receiver.withhold}

    @app.post("/control/release")
    async def release(body: ReleaseIn | None = None):
        count = body.count if body else None
        return {"released": await receiver.release_receipts(count)}

    @app.post("/control/goaway")
    async def goaway(body: GoawayIn | None = None):
        last = body.last_stream_id if body else None
        try:
            receipts = _receipt_count(body.receipts if body else None)
        except ValueError as exc:
            raise HTTPException(422, str(exc))
        return {"goaway": await receiver.send_goaway(last, receipts)}

    @app.post("/control/disconnect")
    async def disconnect():
        return {"closed": await receiver.disconnect_all()}

    @app.post("/control/reset")
    async def reset():
        await receiver.reset()
        return {"reset": True}

    @app.get("/stats")
    async def stats():
        return receiver.stats()

    return app


# --------------------------------------------------------------------- main
async def _serve():
    import uvicorn

    name = os.environ.get("RECEIVER_NAME", "receiver")
    host = os.environ.get("HOST", "0.0.0.0")
    data_port = int(os.environ.get("DATA_PORT", "9001"))
    control_port = int(os.environ.get("CONTROL_PORT", "19001"))
    delay_ms = int(os.environ.get("ARCHIVE_PROCESS_DELAY_MS", "0"))

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(name)s %(message)s")
    receiver = ArchiveReceiver(name, process_delay_ms=delay_ms)
    receiver.start_worker()
    server = await asyncio.start_server(receiver.handle_connection,
                                        host, data_port)
    log.info("[%s] h2c data port %d, control port %d, delay %dms",
             name, data_port, control_port, delay_ms)
    config = uvicorn.Config(make_control_app(receiver), host=host,
                            port=control_port, log_level="warning")
    uvi = uvicorn.Server(config)
    async with server:
        await asyncio.gather(server.serve_forever(), uvi.serve())


def main():
    asyncio.run(_serve())


if __name__ == "__main__":
    main()
