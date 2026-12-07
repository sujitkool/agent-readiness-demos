"""The recall you missed: three scenes, one MCP Events subscription.

Synthetic drugs, synthetic notices. Not for clinical use.

    python run_demo.py

Starts the mock feed on localhost, runs a safety guard against it on a
simulated clock, and exits non-zero if any outcome differs from the expected.
"""

import json
import os
import shutil
import sys
import tempfile
from datetime import datetime, timezone

from feed_server import Clock, SafetyFeed, serve
from safety_guard import SafetyGuard, SimulatedCrash

FORMULARY = {
    "Fictazine": "anticoagulant",
    "Mockoprofen": "nsaid",
    "Placebrin": "statin",
    "Synthemab": "biologic",
    "Demovir": "antiviral",
}

clock = Clock(datetime(2026, 11, 24, 8, 0, tzinfo=timezone.utc))
failures = []


def stamp():
    return clock.now.strftime("%b %d %H:%M")


def say(who, text):
    print(f"  {stamp()}  {who:<9} {text}")


def scene(title, subtitle):
    print(f"\n== {title}\n   {subtitle}\n")


def guard(state_path, label="guard", **kw):
    return SafetyGuard(URL, state_path, FORMULARY, log=lambda t: say(label, t), now=lambda: clock.now, **kw)


def publish(notice_id, drug, action):
    FEED.publish(notice_id, drug, FORMULARY[drug], action)
    say("feed", f"{notice_id} {action}: {drug}")


def ask(g, drug, expect_allowed, label="assistant"):
    allowed, reason = g.check(drug)
    verdict = "can suggest" if allowed else "won't suggest"
    say(label, f"{drug}? {verdict} ({reason})")
    if allowed != expect_allowed:
        failures.append(f"{label}: {drug} expected allowed={expect_allowed}, got {allowed}")
    return allowed


def main():
    global FEED, URL
    FEED = SafetyFeed(clock)  # event log keeps 8 hours; the registry keeps everything
    server, URL = serve(FEED)
    work = tempfile.mkdtemp(prefix="mcp-events-recall-")
    state = os.path.join(work, "guard_state.json")

    print("MCP Events demo: the recall you missed")
    print("synthetic data, not for clinical use; event: drug.safety_notice; delivery: poll")

    # ------------------------------------------------------------------
    scene("Scene 1: normal operation",
          "A recall arrives and the drug leaves the assistant within one poll.")
    g = guard(state)
    g.start()
    clock.advance(minutes=5)
    publish("N-1001", "Fictazine", "recall")
    clock.advance(seconds=30)
    g.poll_once()
    ask(g, "Fictazine", False)
    ask(g, "Mockoprofen", True)

    # ------------------------------------------------------------------
    scene("Scene 2: offline 10 minutes, then a crash mid-batch",
          "The cursor brings back what was missed; eventId stops a double page.")
    say("guard", "offline (deploy)")
    clock.advance(minutes=2)
    publish("N-1002", "Mockoprofen", "recall")
    clock.advance(minutes=4)
    publish("N-1003", "Placebrin", "advisory")
    clock.advance(minutes=4)
    g = guard(state)
    g.start()
    try:
        g.poll_once(crash_after=1)
    except SimulatedCrash:
        say("guard", "CRASH after 1 of 2 events, before the batch cursor was saved")
    g = guard(state)
    g.start()
    g.poll_once()
    pages = [p for p in g.state["pages"] if p.startswith("N-1002")]
    say("check", f"pharmacist paged {len(pages)} time(s) for N-1002")
    if len(pages) != 1:
        failures.append(f"N-1002 paged {len(pages)} times")
    ask(g, "Mockoprofen", False)
    ask(g, "Placebrin", True)

    # ------------------------------------------------------------------
    scene("Scene 3: offline 24 hours; the feed keeps 8 hours of events",
          "On-call is paged at 15 minutes, but the fix takes 24 hours: long enough for a recall to age out.")
    naive_state = os.path.join(work, "naive_state.json")
    shutil.copy(state, naive_state)
    say("guard", "offline (site outage); a naive copy that ignores `truncated` is offline too")
    clock.advance(minutes=16)
    assistant = guard(state, label="assistant")  # the assistant reads the guard's saved state
    ask(assistant, "Placebrin", False)
    naive_side = SafetyGuard(URL, naive_state, FORMULARY, honor_truncated=False, log=lambda t: None, now=lambda: clock.now)
    if naive_side.check("Placebrin")[0]:
        failures.append("naive copy kept suggesting during the outage")
    say("check", "naive copy gives the same answer during the outage (same rule)")
    clock.advance(hours=3)
    publish("N-1004", "Synthemab", "recall")
    clock.advance(hours=6)
    ask(assistant, "Synthemab", False)
    clock.advance(hours=14, minutes=44)  # back exactly 24 hours after going down
    say("feed", "N-1004 is now past the 8-hour event window, still in force in the registry")

    print()
    naive = guard(naive_state, label="naive", honor_truncated=False)
    naive.start()
    naive.poll_once()
    ask(naive, "Synthemab", True, label="assistant")
    say("check", "first poll made the naive client look fresh; it recommends a recalled drug")

    print()
    g = guard(state)
    g.start()
    result = g.poll_once()
    say("wire", f"poll result {json.dumps(result)}")
    ask(g, "Demovir", False)
    g.reconcile()
    ask(g, "Synthemab", False)
    ask(g, "Demovir", True)

    # ------------------------------------------------------------------
    print("\n== Outcome for Synthemab, recalled during the outage")
    print("   during the outage, both clients: no drug suggestions, on-call paged")
    print(f"   after reconnecting, honors truncated:  {'blocked' if not g.check('Synthemab')[0] else 'ALLOWED'}")
    print(f"   after reconnecting, ignores truncated: {'blocked' if not naive.check('Synthemab')[0] else 'ALLOWED'}")

    server.shutdown()
    shutil.rmtree(work)
    if failures:
        print("\nUNEXPECTED:\n  " + "\n  ".join(failures))
        return 1
    print("\nAll outcomes as expected.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
