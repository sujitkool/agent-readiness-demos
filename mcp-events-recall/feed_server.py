"""Mock drug-safety feed exposed as an MCP server with the Events extension.

Synthetic data only. Not for clinical use.

Implements the small subset of MCP revision 2026-07-28 and the Events
extension (Beta, io.modelcontextprotocol/events) that the demo needs, over
Streamable HTTP with plain JSON responses:

    server/discover   advertises the Events extension
    events/list       one event type, drug.safety_notice, poll delivery only
    events/poll       cursor resume, maxAgeMs, maxEvents, hasMore, truncated
    tools/list        one tool
    tools/call        list_active_safety_notices: the authoritative read

The feed keeps its event log for a retention window (8 hours by default). The
registry of active notices is kept forever. That split is the point of the
demo: the event stream is fast but forgetful, the registry is slow but true.

Run standalone:  python feed_server.py --port 8765
"""

import argparse
import json
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PROTOCOL_VERSION = "2026-07-28"
EVENTS_EXT = "io.modelcontextprotocol/events"
EVENT_NAME = "drug.safety_notice"
TOOL_NAME = "list_active_safety_notices"
POLL_INTERVAL_MS = 30_000
DEFAULT_MAX_EVENTS = 50
ACTIONS = ("recall", "advisory")

# JSON-RPC error codes (Events spec, "Error Handling").
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
HEADER_MISMATCH = -32020
UNSUPPORTED_PROTOCOL_VERSION = -32022
NOT_FOUND = -32023

NOTICE_SCHEMA = {
    "type": "object",
    "properties": {
        "notice_id": {"type": "string"},
        "drug": {"type": "string"},
        "drug_class": {"type": "string"},
        "action": {"type": "string", "enum": list(ACTIONS)},
    },
    "required": ["notice_id", "drug", "drug_class", "action"],
}

EVENT_TYPE = {
    "name": EVENT_NAME,
    "description": "Fires when a safety notice (recall or advisory) is issued for a drug.",
    "delivery": ["poll"],
    "inputSchema": {
        "type": "object",
        "properties": {
            "drug_class": {
                "type": "string",
                "description": "Only notices for this drug class. Omit for all.",
            }
        },
        "additionalProperties": False,
    },
    # Payload minimality: IDs and triage fields only, no free text.
    "payloadSchema": NOTICE_SCHEMA,
}

TOOL = {
    "name": TOOL_NAME,
    "description": "Authoritative list of safety notices currently in force.",
    "inputSchema": {
        "type": "object",
        "properties": {"drug_class": {"type": "string"}},
        "additionalProperties": False,
    },
}


class RpcError(Exception):
    def __init__(self, code, message, data=None, http_status=200):
        super().__init__(message)
        self.code, self.message, self.data, self.http_status = code, message, data, http_status

    def to_json(self):
        err = {"code": self.code, "message": self.message}
        if self.data is not None:
            err["data"] = self.data
        return err


class Clock:
    """Simulated clock so the demo can skip days in milliseconds."""

    def __init__(self, start):
        self.now = start

    def advance(self, **kwargs):
        self.now += timedelta(**kwargs)


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SafetyFeed:
    """The upstream system: an event log with retention, plus a registry."""

    def __init__(self, clock, retention=timedelta(hours=8)):
        self.clock = clock
        self.retention = retention
        self._log = []  # (seq, datetime, occurrence), seq starts at 1
        self._active = {}  # drug -> notice data; never expires
        self._lock = threading.Lock()

    def publish(self, notice_id, drug, drug_class, action):
        if action not in ACTIONS:
            raise ValueError(action)
        data = {"notice_id": notice_id, "drug": drug, "drug_class": drug_class, "action": action}
        with self._lock:
            seq = len(self._log) + 1
            now = self.clock.now
            # eventId is the upstream notice ID, so a replay carries the same ID.
            occ = {"eventId": notice_id, "name": EVENT_NAME, "timestamp": iso(now), "data": data}
            self._log.append((seq, now, occ))
            if action == "recall":
                self._active[drug] = data
        return occ

    # -- events/poll ------------------------------------------------------

    def poll(self, arguments, cursor, max_age_ms=None, max_events=None):
        drug_class = _check_arguments(arguments)
        limit = max_events if max_events else DEFAULT_MAX_EVENTS
        with self._lock:
            head = len(self._log)
            if cursor is None:  # start from now
                return _poll_result([], _encode(head))
            pos = _decode(cursor)
            floor = self.clock.now - self.retention
            if max_age_ms is not None:
                floor = max(floor, self.clock.now - timedelta(milliseconds=max_age_ms))
            retained = [seq for seq, ts, _ in self._log if ts >= floor]
            servable_from = retained[0] - 1 if retained else head
            if pos < servable_from:
                # Events between the cursor and the floor are gone.
                return _poll_result([], _encode(servable_from), truncated=True)
            events, new_pos, has_more = [], pos, False
            for seq, _, occ in self._log[pos:]:
                if len(events) == limit:
                    has_more = True
                    break
                new_pos = seq
                if drug_class is None or occ["data"]["drug_class"] == drug_class:
                    events.append(occ)
            return _poll_result(events, _encode(new_pos), has_more=has_more)

    # -- tools/call -------------------------------------------------------

    def active_notices(self, drug_class=None):
        with self._lock:
            return [
                n for n in self._active.values()
                if drug_class is None or n["drug_class"] == drug_class
            ]


def _check_arguments(arguments):
    if arguments is None:
        return None
    if not isinstance(arguments, dict):
        raise RpcError(INVALID_PARAMS, "arguments must be an object")
    unknown = set(arguments) - {"drug_class"}
    if unknown:
        raise RpcError(INVALID_PARAMS, f"unknown arguments: {sorted(unknown)}")
    dc = arguments.get("drug_class")
    if dc is not None and not isinstance(dc, str):
        raise RpcError(INVALID_PARAMS, "drug_class must be a string")
    return dc


def _poll_result(events, cursor, truncated=False, has_more=False):
    return {
        "resultType": "complete",
        "events": events,
        "cursor": cursor,
        "truncated": truncated,
        "hasMore": has_more,
        "nextPollMs": POLL_INTERVAL_MS,
    }


# Cursors are opaque to clients. This one happens to be a log position.
def _encode(pos):
    return f"pos-{pos}"


def _decode(cursor):
    if not isinstance(cursor, str) or not cursor.startswith("pos-"):
        raise RpcError(INVALID_PARAMS, "unrecognized cursor")
    try:
        pos = int(cursor[4:])
    except ValueError:
        raise RpcError(INVALID_PARAMS, "unrecognized cursor") from None
    if pos < 0:
        raise RpcError(INVALID_PARAMS, "unrecognized cursor")
    return pos


# -- JSON-RPC dispatch -------------------------------------------------------

def handle_rpc(feed, method, params):
    params = params or {}
    if method == "server/discover":
        return {
            "resultType": "complete",
            "supportedVersions": [PROTOCOL_VERSION],
            "capabilities": {"tools": {}, "extensions": {EVENTS_EXT: {}}},
            "_meta": {"io.modelcontextprotocol/serverInfo": {"name": "mock-safety-feed", "version": "0.1.0"}},
        }
    if method == "events/list":
        return {"resultType": "complete", "events": [EVENT_TYPE]}
    if method == "events/poll":
        if params.get("name") != EVENT_NAME:
            raise RpcError(NOT_FOUND, "unknown event", {"kind": "event"})
        return feed.poll(
            params.get("arguments"),
            params.get("cursor"),
            params.get("maxAgeMs"),
            params.get("maxEvents"),
        )
    if method == "tools/list":
        return {"resultType": "complete", "tools": [TOOL]}
    if method == "tools/call":
        if params.get("name") != TOOL_NAME:
            raise RpcError(INVALID_PARAMS, "unknown tool")
        notices = feed.active_notices(_check_arguments(params.get("arguments")))
        body = {"notices": notices}
        return {
            "resultType": "complete",
            "content": [{"type": "text", "text": json.dumps(body)}],
            "structuredContent": body,
        }
    raise RpcError(METHOD_NOT_FOUND, f"method not found: {method}", http_status=404)


NAMED_METHODS = {"events/poll", "tools/call"}  # carry an Mcp-Name header


def make_handler(feed):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/mcp":
                self.send_error(404)
                return
            try:
                msg = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            except (ValueError, json.JSONDecodeError):
                self._reply(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}})
                return
            rid = msg.get("id")
            try:
                self._check_headers(msg)
                result = handle_rpc(feed, msg.get("method"), msg.get("params"))
                self._reply(200, {"jsonrpc": "2.0", "id": rid, "result": result})
            except RpcError as e:
                self._reply(e.http_status, {"jsonrpc": "2.0", "id": rid, "error": e.to_json()})

        def _check_headers(self, msg):
            version = self.headers.get("MCP-Protocol-Version")
            if version != PROTOCOL_VERSION:
                raise RpcError(UNSUPPORTED_PROTOCOL_VERSION, "Unsupported protocol version",
                               {"supported": [PROTOCOL_VERSION], "requested": version}, http_status=400)
            meta = (msg.get("params") or {}).get("_meta") or {}
            if meta.get("io.modelcontextprotocol/protocolVersion") != version:
                raise RpcError(HEADER_MISMATCH, "MCP-Protocol-Version header does not match _meta", http_status=400)
            if self.headers.get("Mcp-Method") != msg.get("method"):
                raise RpcError(HEADER_MISMATCH, "Mcp-Method header does not match body", http_status=400)
            if msg.get("method") in NAMED_METHODS:
                name = (msg.get("params") or {}).get("name")
                if self.headers.get("Mcp-Name") != name:
                    raise RpcError(HEADER_MISMATCH, "Mcp-Name header does not match body", http_status=400)

        def _reply(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    return Handler


def serve(feed, host="127.0.0.1", port=0):
    """Start the server on a background thread. Returns (server, url)."""
    server = ThreadingHTTPServer((host, port), make_handler(feed))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://{host}:{server.server_address[1]}/mcp"


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--port", type=int, default=8765)
    args = ap.parse_args()

    class WallClock:
        @property
        def now(self):
            return datetime.now(timezone.utc)

    feed = SafetyFeed(WallClock())
    feed.publish("N-0001", "Fictazine", "anticoagulant", "recall")
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(feed))
    print(f"mock safety feed on http://127.0.0.1:{args.port}/mcp (synthetic data, not for clinical use)")
    server.serve_forever()
