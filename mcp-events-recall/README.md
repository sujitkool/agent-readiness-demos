# The recall you missed: an MCP Events demo

> Synthetic drugs and notices. Not for clinical use. Built against the MCP Events extension while it is in Beta, so the wire format may still change.

An AI assistant should stop suggesting a drug as soon as it is recalled. In this demo, the assistant's allowed-drug list subscribes to a safety feed through MCP Events. The subscriber is then taken offline for 24 hours, and the feed only keeps 8 hours of events. A recall issued during the outage drops out of the feed's history before the subscriber comes back.

Events gives the client two signals for this, and the demo needs both:

- During the outage: every successful poll returns a fresh cursor, even when nothing happened, so polls double as a heartbeat. After 15 minutes without one, the assistant stops suggesting drugs and pages on-call. Without this rule it would keep suggesting from a stale list, recalled drug included, for the whole outage.
- After the outage: when a client resumes from a cursor the server can no longer serve, the poll result says `truncated: true`. The first poll after reconnecting makes the client look healthy again, so this flag is the only thing that stops it from going straight back to suggesting the recalled drug.

Two copies of the same client go through the outage. Both have the heartbeat rule; only one honors `truncated`:

```
== Outcome for Synthemab, recalled during the outage
   during the outage, both clients: no drug suggestions, on-call paged
   after reconnecting, honors truncated:  blocked
   after reconnecting, ignores truncated: ALLOWED
```

MCP's older notifications had no cursor, so a client that missed one couldn't tell. With Events, both "we stopped hearing from the feed" and "we may have missed something" are signals the client can detect and act on, which turns "we hope the control worked" into a statement you can show an auditor.

## Run it

Python 3.10 or later, standard library only.

```
python run_demo.py        # three scenes, under a second; exits 1 if any outcome is off
python -m unittest        # 31 tests
python feed_server.py     # the mock feed on http://127.0.0.1:8765/mcp, for poking with curl
```

```
curl -s http://127.0.0.1:8765/mcp \
  -H 'Content-Type: application/json' -H 'MCP-Protocol-Version: 2026-07-28' \
  -H 'Mcp-Method: events/poll' -H 'Mcp-Name: drug.safety_notice' \
  -d '{"jsonrpc":"2.0","id":1,"method":"events/poll","params":{"name":"drug.safety_notice","cursor":"pos-0","_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}'
```

## The three scenes

The demo runs on a simulated clock, so a day passes in milliseconds.

1. Normal operation. The feed issues a recall for Fictazine. On its next poll the guard blocks the drug and pages the pharmacist.
2. Offline 10 minutes, then a crash mid-batch. Two notices arrive while the guard is down for a deploy, which is inside the 15-minute limit, so the assistant keeps working. The guard resumes from its stored cursor, handles the first notice, and crashes before saving the batch cursor. On restart the poll replays the batch. The guard recognizes the first notice by its `eventId` and skips it, so the pharmacist is paged once.
3. Offline 24 hours. Sixteen minutes in, the assistant refuses drug suggestions and on-call is paged, but the fix takes a day. A recall for Synthemab issued three hours into the outage is 21 hours old at reconnection, past the feed's 8-hour window. On reconnecting, the poll comes back with `truncated: true` and no events. The guard suspends every drug answer, re-reads the registry of active notices with a tool call, finds the Synthemab recall, and reopens everything else. The naive copy's first poll makes it look fresh, and it goes back to recommending Synthemab.

```mermaid
sequenceDiagram
    participant A as Assistant
    participant G as Safety guard (MCP client)
    participant F as Safety feed (MCP server)
    Note over G: offline from Nov 24 08:15
    A->>G: Synthemab? (Nov 24 17:31)
    G-->>A: no: feed silent since Nov 24 08:15
    Note over G: back Nov 25 08:15, stored cursor pos-3
    G->>F: events/poll {name: drug.safety_notice, cursor: pos-3}
    F-->>G: {events: [], cursor: pos-4, truncated: true}
    Note over G: fail closed: all drug answers suspended
    G->>F: tools/call list_active_safety_notices
    F-->>G: {notices: [Fictazine, Mockoprofen, Synthemab]}
    Note over G: Synthemab blocked, suspension lifted
```

## The policy between event and action

The spec requires no particular policy. Its [Governance section](https://github.com/modelcontextprotocol/ext-events/blob/c77b84395eff0ae32f53b0516c2214fe276ed050/specification/beta/events/events.mdx#L845) says clients "SHOULD support policy evaluation between event receipt and action execution" and leaves the policy itself to the application. These five rules, in `safety_guard.py`, are this demo's answer for drug recalls:

1. Events can only narrow access. A recall blocks a drug. No event payload can unblock one; only a read of the authoritative registry can. A forged or replayed event can at worst take a drug off the list, never put one back.
2. Silence isn't safety. Without a heartbeat, "no recalls today" and "we stopped listening" look the same. After 15 minutes without a successful poll the assistant stops suggesting drugs and on-call is paged, once per silence. That turns an invisible risk into an outage someone fixes.
3. A gap means fail closed. On `truncated: true` every drug answer is suspended until the guard reconciles against the registry. For a few seconds the assistant suggests nothing, which is the cost of never suggesting a recalled drug.
4. Payloads are untrusted. A payload that doesn't match the expected shape is handled like a gap: suspend and reconcile. The guard never guesses which drug a malformed notice meant.
5. One side effect per `eventId`. Delivery is at least once, and replays after a crash are normal. Paging the pharmacist twice for one recall teaches them to ignore pages.

The 15-minute limit and the choice to fail closed are policy decisions, not technical ones. A deployment could instead keep suggesting drugs with a "verify against the pharmacy system" warning; that keeps the assistant useful but sends every suggestion to a person.

The server side follows the spec's payload-minimality advice: a notice carries an ID, a drug, a class and an action, with no free text for a prompt injection to ride in on.

## What is and isn't here

Implemented, following the spec text at the commit pinned below: `server/discover` advertising `io.modelcontextprotocol/events`, `events/list`, `events/poll` with `cursor`, `maxAgeMs`, `maxEvents`, `hasMore`, `truncated` and `nextPollMs`, a `tools/call` for the registry, the `MCP-Protocol-Version`, `Mcp-Method` and `Mcp-Name` headers, and the spec's error codes.

Left out:

- Push (`events/stream`) and webhook (`events/subscribe`) delivery. Poll is the mode where the cursor logic is easiest to see, and the guard's rules don't depend on the mode. With push, the stream's heartbeat would feed rule 2; with webhooks, the subscription refresh would.
- A separate watchdog. Here the on-call page fires the first time the assistant asks about a drug after the limit. A real deployment would page from a timer, whether or not anyone asks.
- Authentication and authorization. The spec requires a permission check at subscribe time and recommends re-checking at delivery time. A real feed would need both.
- Bounded dedupe state. The `seen` list grows forever; a real client would keep IDs for the feed's retention window.
- One crash window remains: if the process dies after paging and before saving that event as seen, the replay pages again. Closing it needs an outbox or an idempotent paging API, which is beyond a demo.

As of 2026-11-24 neither the Python SDK (`mcp` 2.3.0) nor the TypeScript SDK (`@modelcontextprotocol/sdk` 1.32.2) ships Events support, so both sides here are hand-written JSON-RPC over HTTP, about 580 lines in total.

## How realistic is this

Roughly, not exactly. US drug recalls run at about 1 to 2 a day nationally (third-party counts of FDA's openFDA enforcement data put 2024 at about 560, of which about 70 were Class I, the most serious tier; see [this ten-year review](https://www.researchsquare.com/article/rs-8747248/v1)). For one hospital's formulary they are much rarer, so a quiet feed is the normal state. That is why rule 2 can't rely on events arriving and uses the poll itself as the heartbeat.

Two simplifications:

- Most real recalls cover specific lots from one manufacturer. They change what a pharmacy dispenses more than what a clinician should prescribe. The demo blocks the whole drug to keep the story simple; a real guard for a prescribing assistant would act on product withdrawals and safety communications, and leave lot recalls to the pharmacy system.
- A feed with a couple of events a day would normally keep days of history. The 8-hour window is a stand-in so that a 24-hour outage can outlast it.

The 15-minute limit should come from how fast your source publishes and how fast harm can happen. It is a setting, not a recommendation.

## Spec version

- Events extension, Beta: [`modelcontextprotocol/ext-events`](https://github.com/modelcontextprotocol/ext-events) at commit `c77b84395eff0ae32f53b0516c2214fe276ed050`, `specification/beta/events/events.mdx`, read 2026-11-24
- MCP protocol revision `2026-07-28`
- Design rationale: [SEP-3415](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/main/seps/3415-events-extension.md)

## Files

| File | What |
|---|---|
| `feed_server.py` | Mock MCP server: an event log with 8-hour retention, plus a registry of active notices that never expires |
| `safety_guard.py` | MCP client that keeps the allowed-drug list, with the five rules above |
| `run_demo.py` | The three scenes, with checks on every outcome |
| `tests/` | 31 tests for the server and the guard |
