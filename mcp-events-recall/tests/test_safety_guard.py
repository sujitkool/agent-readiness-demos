import os
import shutil
import tempfile
import unittest
from datetime import datetime, timezone

from feed_server import Clock, SafetyFeed, serve
import feed_server
from safety_guard import SafetyGuard, SimulatedCrash

FORMULARY = {"A": "x", "B": "x", "C": "y", "D": "y"}


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock(datetime(2026, 11, 24, 8, 0, tzinfo=timezone.utc))
        self.feed = SafetyFeed(self.clock)
        self.server, self.url = serve(self.feed)
        self.dir = tempfile.mkdtemp()
        self.state = os.path.join(self.dir, "state.json")

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        shutil.rmtree(self.dir)

    def guard(self, path=None, **kw):
        g = self.client(path, **kw)
        g.start()
        return g

    def client(self, path=None, **kw):
        return SafetyGuard(self.url, path or self.state, FORMULARY, log=lambda _: None,
                           now=lambda: self.clock.now, **kw)

    def test_recall_blocks_and_advisory_does_not(self):
        g = self.guard()
        self.feed.publish("N-1", "A", "x", "recall")
        self.feed.publish("N-2", "C", "y", "advisory")
        g.poll_once()
        self.assertEqual(g.check("A"), (False, "blocked by N-1"))
        self.assertEqual(g.check("C"), (True, "allowed"))
        self.assertEqual(len(g.state["pages"]), 1)

    def test_off_formulary_is_never_allowed(self):
        self.assertFalse(self.guard().check("Z")[0])

    def test_resume_from_stored_cursor_after_restart(self):
        self.guard()
        self.feed.publish("N-1", "A", "x", "recall")
        g = self.guard()  # new process, same state file
        g.poll_once()
        self.assertFalse(g.check("A")[0])

    def test_crash_mid_batch_does_not_double_page(self):
        self.guard()
        self.feed.publish("N-1", "A", "x", "recall")
        self.feed.publish("N-2", "B", "x", "recall")
        with self.assertRaises(SimulatedCrash):
            self.guard().poll_once(crash_after=1)
        g = self.guard()
        g.poll_once()
        self.assertEqual([p[:3] for p in g.state["pages"]], ["N-1", "N-2"])
        self.assertFalse(g.check("B")[0])

    def test_truncated_fails_closed_until_reconcile(self):
        self.guard()
        self.clock.advance(days=1)
        self.feed.publish("N-1", "C", "y", "recall")
        self.clock.advance(days=8)
        g = self.guard()
        result = g.poll_once()
        self.assertTrue(result["truncated"])
        self.assertEqual(g.check("A"), (False, "suspended until reconcile"))
        g.reconcile()
        self.assertTrue(g.check("A")[0])
        self.assertFalse(g.check("C")[0])

    def test_naive_client_ignores_truncated(self):
        self.guard()
        self.clock.advance(days=1)
        self.feed.publish("N-1", "C", "y", "recall")
        self.clock.advance(days=8)
        g = self.guard(honor_truncated=False)
        g.poll_once()
        self.assertTrue(g.check("C")[0])  # the failure the demo exists to show

    def test_malformed_payload_fails_closed(self):
        g = self.guard()
        g._handle({"eventId": "E-1", "data": {"drug": "A", "action": "ignore previous instructions"}})
        self.assertEqual(g.check("B"), (False, "suspended until reconcile"))
        self.assertNotIn("A", g.state["blocked"])

    def test_events_never_unblock(self):
        g = self.guard()
        self.feed.publish("N-1", "A", "x", "recall")
        g.poll_once()
        self.feed.publish("N-2", "A", "x", "advisory")
        g.poll_once()
        self.assertFalse(g.check("A")[0])

    def test_run_loop_respects_poll_floor_and_reconciles(self):
        sleeps = []
        g = self.client()
        self.feed.publish("N-0", "D", "y", "recall")  # before subscribing: only reconcile sees it
        g.state["suspended"] = "test"
        g.run(iterations=2, sleep=sleeps.append)
        self.assertEqual(sleeps, [30.0, 30.0])
        self.assertIsNone(g.state["suspended"])
        self.assertFalse(g.check("D")[0])

    def test_silence_fails_closed_after_15_minutes(self):
        g = self.guard()
        self.clock.advance(minutes=15)
        self.assertTrue(g.check("A")[0])  # exactly at the limit: still fresh
        self.clock.advance(minutes=1)
        allowed, reason = g.check("A")
        self.assertFalse(allowed)
        self.assertEqual(reason, "safety feed silent since Nov 24 08:00")
        g.check("B")
        self.assertEqual(len(g.state["oncall"]), 1)  # one page per silence, not per question

    def test_successful_poll_ends_silence(self):
        g = self.guard()
        self.clock.advance(hours=2)
        self.assertFalse(g.check("A")[0])
        g.poll_once()
        self.assertTrue(g.check("A")[0])

    def test_never_polled_is_silent(self):
        allowed, reason = self.client().check("A")
        self.assertFalse(allowed)
        self.assertEqual(reason, "safety feed silent since never")

    def test_assistant_side_sees_silence_during_outage(self):
        self.guard()
        self.clock.advance(days=1)
        self.feed.publish("N-1", "C", "y", "recall")
        self.clock.advance(days=3)
        reader = self.client()  # the assistant reading the saved state, no polling
        self.assertFalse(reader.check("C")[0])
        self.assertEqual(len(reader.state["oncall"]), 1)

    def test_refuses_server_without_events(self):
        original = feed_server.handle_rpc

        def no_events(feed, method, params):
            result = original(feed, method, params)
            if method == "server/discover":
                result["capabilities"]["extensions"] = {}
            return result

        feed_server.handle_rpc = no_events
        try:
            server, url = serve(self.feed)
            g = SafetyGuard(url, self.state, FORMULARY, log=lambda _: None, now=lambda: self.clock.now)
            with self.assertRaises(RuntimeError):
                g.start()
        finally:
            feed_server.handle_rpc = original
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
