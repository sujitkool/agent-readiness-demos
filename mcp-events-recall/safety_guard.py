"""Client side: keeps an AI assistant's allowed-drug list in step with a
safety feed, using MCP Events poll delivery.

Synthetic data only. Not for clinical use.

The Events spec leaves one slot open on purpose: "Clients SHOULD support
policy evaluation between event receipt and action execution. The policy
language is an application concern." This file is a small, concrete answer
for one case. Five rules:

1. Events can only narrow. A recall notice blocks a drug. Nothing in an event
   payload can unblock one; only a read of the authoritative registry can.
2. Silence isn't safety. Every successful poll is a heartbeat, even an empty
   one. If the last one is older than 15 minutes, drug answers stop and
   on-call is paged: "no recalls" and "not listening" look the same otherwise.
3. A gap means fail closed. If the server says `truncated: true`, notices may
   have been missed, so every drug is suspended until a reconcile. This is
   also what stops the first poll after an outage from lifting rule 2 early.
4. Payloads are untrusted. A payload that doesn't match the expected shape is
   treated like a gap, not acted on.
5. Side effects happen once per eventId. Delivery is at least once; paging the
   pharmacist twice for one recall is how alert fatigue starts.
"""

import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

PROTOCOL_VERSION = "2026-07-28"
EVENTS_EXT = "io.modelcontextprotocol/events"
EVENT_NAME = "drug.safety_notice"
TOOL_NAME = "list_active_safety_notices"
MIN_POLL_MS = 1000  # spec: clients SHOULD apply a floor so a server can't induce a tight loop
MAX_SILENCE = timedelta(minutes=15)


class McpError(Exception):
    def __init__(self, code, message, data=None):
        super().__init__(f"{code} {message}")
        self.code, self.message, self.data = code, message, data


class SimulatedCrash(Exception):
    """Raised by the demo to kill the guard partway through a batch."""


class McpHttpClient:
    """Minimal Streamable HTTP client: one JSON request, one JSON response."""

    def __init__(self, url):
        self.url = url
        self._next_id = 0

    def call(self, method, params=None, name=None):
        self._next_id += 1
        params = dict(params or {})
        params["_meta"] = {
            "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
            "io.modelcontextprotocol/clientCapabilities": {"extensions": {EVENTS_EXT: {}}},
        }
        body = json.dumps({"jsonrpc": "2.0", "id": self._next_id, "method": method, "params": params}).encode()
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "MCP-Protocol-Version": PROTOCOL_VERSION,
            "Mcp-Method": method,
        }
        if name is not None:
            headers["Mcp-Name"] = name
        req = urllib.request.Request(self.url, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                msg = json.loads(resp.read())
        except urllib.error.HTTPError as e:
            msg = json.loads(e.read())
        if "error" in msg:
            err = msg["error"]
            raise McpError(err["code"], err["message"], err.get("data"))
        return msg["result"]


def _valid_notice(data):
    return (
        isinstance(data, dict)
        and all(isinstance(data.get(k), str) and data.get(k) for k in ("notice_id", "drug", "drug_class"))
        and data.get("action") in ("recall", "advisory")
    )


class SafetyGuard:
    def __init__(self, url, state_path, formulary, honor_truncated=True, log=print,
                 now=lambda: datetime.now(timezone.utc), max_silence=MAX_SILENCE):
        """formulary: {drug: drug_class}. honor_truncated=False builds the
        naive client the demo uses for contrast. now is injectable so the demo
        can run on a simulated clock."""
        self.rpc = McpHttpClient(url)
        self.state_path = state_path
        self.formulary = formulary
        self.honor_truncated = honor_truncated
        self.log = log
        self.now = now
        self.max_silence = max_silence
        self.state = self._load()

    # -- durable state ----------------------------------------------------

    def _load(self):
        if os.path.exists(self.state_path):
            with open(self.state_path) as f:
                return json.load(f)
        return {"cursor": None, "seen": [], "blocked": {}, "suspended": None, "pages": [],
                "last_poll_ok": None, "oncall_paged_for": None, "oncall": []}

    def _save(self):
        tmp = self.state_path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.state, f, indent=2)
        os.replace(tmp, self.state_path)  # atomic on POSIX

    # -- subscription -----------------------------------------------------

    def start(self):
        """Check the server offers the event over poll; bootstrap the cursor."""
        caps = self.rpc.call("server/discover")["capabilities"]
        if EVENTS_EXT not in caps.get("extensions", {}):
            raise RuntimeError("server does not advertise the Events extension")
        types = {t["name"]: t for t in self.rpc.call("events/list")["events"]}
        if "poll" not in types.get(EVENT_NAME, {}).get("delivery", []):
            raise RuntimeError(f"{EVENT_NAME} is not available over poll")
        if self.state["cursor"] is None:
            result = self._poll(None)
            self.state["cursor"] = result["cursor"]
            self.state["last_poll_ok"] = self.now().isoformat()
            self._save()
            self.log(f"subscribed to {EVENT_NAME} from now (cursor {result['cursor']})")
        else:
            self.log(f"resuming {EVENT_NAME} from stored cursor {self.state['cursor']}")

    def _poll(self, cursor):
        params = {"name": EVENT_NAME, "arguments": {}, "cursor": cursor}
        return self.rpc.call("events/poll", params, name=EVENT_NAME)

    def poll_once(self, crash_after=None):
        """One poll. Returns the raw result. crash_after=N raises
        SimulatedCrash after N new events are handled, before the batch's
        cursor is saved."""
        result = self._poll(self.state["cursor"])
        if result.get("truncated"):
            self.log(f"events/poll -> truncated=true, events=[], fresh cursor {result['cursor']}")
            if self.honor_truncated:
                self._suspend("possible missed notices: feed returned truncated=true")
            else:
                self.log("  (naive client: ignores truncated and carries on)")
        handled = 0
        for occ in result["events"]:
            if occ["eventId"] in self.state["seen"]:
                self.log(f"duplicate {occ['eventId']} skipped: no second page")
                continue
            if crash_after is not None and handled == crash_after:
                raise SimulatedCrash()
            self._handle(occ)
            handled += 1
        # The poll cursor covers the whole batch, so it is saved last. A crash
        # before this line replays the batch; the seen set absorbs the replay.
        self.state["cursor"] = result["cursor"]
        self.state["last_poll_ok"] = self.now().isoformat()  # the heartbeat for rule 2
        self._save()
        return result

    def _handle(self, occ):
        data = occ.get("data")
        if not _valid_notice(data):
            self.log(f"malformed payload on {occ.get('eventId')}: not acted on")
            self._suspend("malformed payload: can't tell which drug it was about")
        elif data["action"] == "recall":
            self.state["blocked"][data["drug"]] = data["notice_id"]
            self.log(f"{data['notice_id']} recall: {data['drug']} blocked")
            self._page(f"{data['notice_id']}: {data['drug']} recalled, removed from assistant")
        else:
            self.log(f"{data['notice_id']} advisory: {data['drug']} stays allowed, logged")
        # Record the event and save before handling the next one, so a crash
        # mid-batch never repeats a side effect that already happened.
        self.state["seen"].append(occ["eventId"])
        self._save()

    def _page(self, text):
        self.state["pages"].append(text)
        self.log(f"  page pharmacist: {text}")

    def _suspend(self, reason):
        self.state["suspended"] = reason
        self._save()
        self.log(f"FAIL CLOSED: all drug answers suspended ({reason})")

    # -- authoritative read -----------------------------------------------

    def reconcile(self):
        """Rebuild the block list from the registry (a tool call, not an event).
        This is the only path that can unblock a drug."""
        result = self.rpc.call("tools/call", {"name": TOOL_NAME, "arguments": {}}, name=TOOL_NAME)
        notices = result["structuredContent"]["notices"]
        before = set(self.state["blocked"])
        self.state["blocked"] = {n["drug"]: n["notice_id"] for n in notices}
        self.state["suspended"] = None
        self._save()
        self.log(f"reconciled from registry via tools/call {TOOL_NAME}: {len(notices)} active recall(s)")
        for drug in sorted(set(self.state["blocked"]) - before):
            nid = self.state["blocked"][drug]
            self.log(f"  {nid}: {drug} recalled while we weren't looking, now blocked")
            self._page(f"{nid}: {drug} recalled (found on reconcile), removed from assistant")

    # -- what the assistant asks ------------------------------------------

    def silent_since(self):
        """When the feed was last heard from, if that is too long ago; else None."""
        last = self.state["last_poll_ok"]
        if last is None:
            return "never"
        if self.now() - datetime.fromisoformat(last) > self.max_silence:
            return last
        return None

    def check(self, drug):
        """Return (allowed, reason). Called before the assistant names a drug."""
        if drug not in self.formulary:
            return False, "not on formulary"
        silent = self.silent_since()
        if silent:
            since = silent if silent == "never" else datetime.fromisoformat(silent).strftime("%b %d %H:%M")
            if self.state["oncall_paged_for"] != silent:  # one page per silence
                self.state["oncall_paged_for"] = silent
                self.state["oncall"].append(f"safety feed silent since {since}")
                self._save()
                self.log(f"  page on-call: safety feed silent since {since}, drug answers stopped")
            return False, f"safety feed silent since {since}"
        if self.state["suspended"]:
            return False, "suspended until reconcile"
        if drug in self.state["blocked"]:
            return False, f"blocked by {self.state['blocked'][drug]}"
        return True, "allowed"

    # -- the loop a real deployment would run -----------------------------

    def run(self, iterations=None, sleep=time.sleep):
        self.start()
        n = 0
        while iterations is None or n < iterations:
            result = self.poll_once()
            if self.state["suspended"]:
                self.reconcile()
            if not result["hasMore"]:
                sleep(max(result["nextPollMs"], MIN_POLL_MS) / 1000)
            n += 1
