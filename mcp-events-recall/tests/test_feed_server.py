import json
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from feed_server import (
    EVENT_NAME, EVENTS_EXT, HEADER_MISMATCH, INVALID_PARAMS, METHOD_NOT_FOUND,
    NOT_FOUND, PROTOCOL_VERSION, UNSUPPORTED_PROTOCOL_VERSION, Clock, RpcError,
    SafetyFeed, handle_rpc, serve,
)

T0 = datetime(2026, 11, 24, 8, 0, tzinfo=timezone.utc)


def feed_with(*notices, retention_days=7):
    clock = Clock(T0)
    feed = SafetyFeed(clock, retention=timedelta(days=retention_days))
    for n in notices:
        feed.publish(*n)
    return clock, feed


class PollTests(unittest.TestCase):
    def test_null_cursor_starts_from_now(self):
        _, feed = feed_with(("N-1", "A", "x", "recall"))
        r = feed.poll({}, None)
        self.assertEqual(r["events"], [])
        self.assertEqual(r["cursor"], "pos-1")
        self.assertFalse(r["truncated"])
        self.assertEqual(r["resultType"], "complete")

    def test_resume_returns_later_events_in_order(self):
        _, feed = feed_with(("N-1", "A", "x", "recall"))
        cur = feed.poll({}, None)["cursor"]
        feed.publish("N-2", "B", "x", "recall")
        feed.publish("N-3", "C", "y", "advisory")
        r = feed.poll({}, cur)
        self.assertEqual([e["eventId"] for e in r["events"]], ["N-2", "N-3"])
        self.assertEqual(set(r["events"][0]), {"eventId", "name", "timestamp", "data"})
        self.assertEqual(feed.poll({}, r["cursor"])["events"], [])

    def test_max_events_sets_has_more(self):
        _, feed = feed_with(*[(f"N-{i}", "A", "x", "advisory") for i in range(3)])
        r = feed.poll({}, "pos-0", max_events=2)
        self.assertEqual(len(r["events"]), 2)
        self.assertTrue(r["hasMore"])
        r = feed.poll({}, r["cursor"], max_events=2)
        self.assertEqual([e["eventId"] for e in r["events"]], ["N-2"])
        self.assertFalse(r["hasMore"])

    def test_filter_skips_other_classes_but_advances_cursor(self):
        _, feed = feed_with(("N-1", "A", "x", "recall"), ("N-2", "B", "y", "recall"))
        r = feed.poll({"drug_class": "y"}, "pos-0")
        self.assertEqual([e["eventId"] for e in r["events"]], ["N-2"])
        self.assertEqual(r["cursor"], "pos-2")

    def test_cursor_older_than_retention_is_truncated(self):
        clock, feed = feed_with(("N-1", "A", "x", "recall"))
        clock.advance(days=1)
        feed.publish("N-2", "B", "x", "recall")
        clock.advance(days=8)
        r = feed.poll({}, "pos-1")
        self.assertTrue(r["truncated"])
        self.assertEqual(r["events"], [])
        self.assertEqual(r["cursor"], "pos-2")

    def test_partial_retention_resumes_from_oldest_retained(self):
        clock, feed = feed_with(("N-1", "A", "x", "recall"))
        clock.advance(days=5)
        feed.publish("N-2", "B", "x", "recall")
        clock.advance(days=3)  # N-1 is 8 days old, N-2 is 3
        r = feed.poll({}, "pos-0")
        self.assertTrue(r["truncated"])
        self.assertEqual(r["cursor"], "pos-1")
        self.assertEqual([e["eventId"] for e in feed.poll({}, r["cursor"])["events"]], ["N-2"])

    def test_max_age_floor_truncates(self):
        clock, feed = feed_with(("N-1", "A", "x", "recall"))
        clock.advance(minutes=10)
        r = feed.poll({}, "pos-0", max_age_ms=5 * 60 * 1000)
        self.assertTrue(r["truncated"])
        self.assertEqual(r["cursor"], "pos-1")

    def test_max_age_within_window_is_not_truncated(self):
        clock, feed = feed_with(("N-1", "A", "x", "recall"))
        clock.advance(minutes=1)
        r = feed.poll({}, "pos-0", max_age_ms=5 * 60 * 1000)
        self.assertFalse(r["truncated"])
        self.assertEqual(len(r["events"]), 1)

    def test_invalid_arguments_and_cursor(self):
        _, feed = feed_with()
        for args, cur in [({"nope": 1}, None), ({"drug_class": 3}, None), ({}, "bogus"), ({}, "pos-x")]:
            with self.assertRaises(RpcError) as cm:
                feed.poll(args, cur)
            self.assertEqual(cm.exception.code, INVALID_PARAMS)

    def test_registry_outlives_event_retention(self):
        clock, feed = feed_with(("N-1", "A", "x", "recall"), ("N-2", "B", "x", "advisory"))
        clock.advance(days=30)
        self.assertEqual([n["notice_id"] for n in feed.active_notices()], ["N-1"])


class DispatchTests(unittest.TestCase):
    def setUp(self):
        _, self.feed = feed_with(("N-1", "A", "x", "recall"))

    def test_discover_advertises_events(self):
        r = handle_rpc(self.feed, "server/discover", {})
        self.assertIn(EVENTS_EXT, r["capabilities"]["extensions"])
        self.assertEqual(r["supportedVersions"], [PROTOCOL_VERSION])

    def test_list_describes_poll_event(self):
        (t,) = handle_rpc(self.feed, "events/list", {})["events"]
        self.assertEqual(t["name"], EVENT_NAME)
        self.assertEqual(t["delivery"], ["poll"])
        self.assertIn("inputSchema", t)
        self.assertIn("payloadSchema", t)

    def test_unknown_event_and_method(self):
        with self.assertRaises(RpcError) as cm:
            handle_rpc(self.feed, "events/poll", {"name": "nope"})
        self.assertEqual(cm.exception.code, NOT_FOUND)
        with self.assertRaises(RpcError) as cm:
            handle_rpc(self.feed, "events/stream", {"name": EVENT_NAME})
        self.assertEqual(cm.exception.code, METHOD_NOT_FOUND)


class HttpTests(unittest.TestCase):
    def setUp(self):
        _, feed = feed_with()
        self.server, self.url = serve(feed)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def post(self, method, params, headers):
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
        req = urllib.request.Request(self.url, data=body, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())

    def headers(self, method, name=None, version=PROTOCOL_VERSION):
        h = {"Content-Type": "application/json", "MCP-Protocol-Version": version, "Mcp-Method": method}
        if name:
            h["Mcp-Name"] = name
        return h

    META = {"_meta": {"io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION}}

    def test_valid_poll(self):
        params = {"name": EVENT_NAME, "cursor": None, **self.META}
        status, msg = self.post("events/poll", params, self.headers("events/poll", EVENT_NAME))
        self.assertEqual(status, 200)
        self.assertEqual(msg["result"]["cursor"], "pos-0")

    def test_mcp_name_mismatch_is_400(self):
        params = {"name": EVENT_NAME, "cursor": None, **self.META}
        status, msg = self.post("events/poll", params, self.headers("events/poll", "other"))
        self.assertEqual(status, 400)
        self.assertEqual(msg["error"]["code"], HEADER_MISMATCH)

    def test_wrong_protocol_version_is_400(self):
        status, msg = self.post("events/list", self.META, self.headers("events/list", version="2025-06-18"))
        self.assertEqual(status, 400)
        self.assertEqual(msg["error"]["code"], UNSUPPORTED_PROTOCOL_VERSION)
        self.assertEqual(msg["error"]["data"]["supported"], [PROTOCOL_VERSION])

    def test_unknown_method_is_404(self):
        status, msg = self.post("events/stream", self.META, self.headers("events/stream"))
        self.assertEqual(status, 404)
        self.assertEqual(msg["error"]["code"], METHOD_NOT_FOUND)


if __name__ == "__main__":
    unittest.main()
