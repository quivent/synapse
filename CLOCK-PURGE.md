# The clock purge

Inventory of every clock left in Relay, Weave and Relay Vision as of December 6, 2026, with a proposal for each. Line numbers are as of that date.

## The rule

Nothing waits on a clock to decide that something is gone, late or done.

- **Binding.** Daemons hold connections to each other and send only events.
- **Just in time.** A route is found gone by the send that needs it (a close, a refused connect, or bytes the kernel gave up on after one try). The finder tells the group.
- **Self-timing events.** Every event is stamped in and out, so a real event times itself. Nothing is sampled.
- **Declared ahead.** Capacities, alternate routes and holdovers are declared ahead, along with any lifetime that is policy rather than a guess.
- **Nothing waits on an event.** A sender keeps working; the result arrives as its own event.
- **Allowed clocks.** A clock is allowed only as a declared rhythm or a declared lifetime that every party knows in advance. A kernel's one-shot rule (one SYN, unacknowledged bytes fail after one try) counts as declared.

## Already purged

| Where | What went |
| --- | --- |
| Valence | Request, idle, startup and fetch limits; connects are one SYN with an alternate route; Server-Timing stamps; `gone(origin)`; streamed child processes with no output cap |
| Relay mesh (`deploy/mesh`) | Probe loop, 300 ms rhythm, collector, `-event-status`, handshake and event deadlines, 1 s status writes |
| Weave crew events | The `uncertain` state; unknown sends take the alternate route, repeats are faults |
| `vision/server/live-comms.py` | 6 s staleness rule (now a pidfd), 10 s pulse, 1 s database retry, `journalctl` limits |
| `vision/server/live-comms.mjs`, `vision/src/topology.js` | 25 s stream kill, 23 s heartbeat-overdue state |
| `vision/server/studio-workers.mjs`, `fleet.mjs`, `assignments.py` | 1.8 s studio timeout, 50 s and 45 s assignment limits, 18 s heartbeat polling loop |

## The keystone: presence becomes binding (agreed)

Today a server is "online" if Central heard a heartbeat in the last 30 seconds (`vision/server/fleet.mjs:102-111`). Every heartbeat, keepalive, idle packet and most deadlines below exist to cope with that.

**Proposal:**
- Fleet servers become mesh peers on held connections to Relay.
- "Online" means bound, and a closed connection is the event that a server left.
- A dead path is found just in time and broadcast as `route.gone`. A server's return is its own connect.
- Revocation travels down the held connection as an event.

The **K** column marks the items this retires outright. **Intent** is why the clock exists, judged from the code, its comments and how it is used. A replacement must still serve that intent. **Status** records Jay's decisions: Approved, In progress, Done, or his amended version.

## A. Heartbeats and keepalives (presence by polling)

**Decision (Jay, December 6):** fleet servers drop their pings entirely and hold direct mesh connections. We are our own middlemen and own the mesh: where a path needs an intermediary, it is one of our mesh nodes, never a third-party box with its own idle limit. No declared keepalive rhythm is kept for fleet traffic.

| ID | Where | Clock | Intent | Proposal | K | Status |
| --- | --- | --- | --- | --- | --- | --- |
| A1 | `vision/server/fleet.mjs:98-111` | Server presence expires 30 s after the last heartbeat; grace periods for new enrollments | Show which servers are online and drop one that stops reporting; the grace lets a new enrollment appear before its first heartbeat | Presence is the held connection; leaving is its close or a `route.gone` | ✓ | Done in code, not deployed: presence reads Relay\'s mesh link (FMVision `9d72bf0882`); Vision trusts it; retirement checks refuse a bound server |
| A2 | `deploy/crew_connector.py:376-398` | Relay heartbeat that must be acknowledged; 5 s read timeout used as a ping loop | Notice a dead link to Relay even while the connector is busy sending (its comment: outbound traffic must not mask a dead link) | The connection's close is the event; no ping | ✓ |  |
| A3 | `deploy/vmfactory_hub.py:609` | WebSocket ping every 15 s | Notice a dead client, and keep idle connections alive through proxies and home routers that drop them | Remove; a send that fails finds the client gone | ✓ | Approved |
| A4 | `Weave/tools/crew/communication_daemon.py:258` | WebSocket ping every 15 s | Notice a dead hub connection, and keep it alive through routers and proxies | Remove; same | ✓ | Approved |
| A5 | `Weave/tools/crew/crew_roster_replica.py:212` | WebSocket ping every 25 s | Notice dead roster subscribers, and keep idle ones alive through proxies | Remove; same | ✓ | Approved |
| A6 | `deploy/studio-workers/worker.py:104` | WebSocket ping every 20 s | Notice dead studio clients, and keep idle ones alive through proxies | Remove; same | ✓ | Done in code, not deployed: no ping; loopback behind an SSH tunnel (Relay `studio-workers/worker.py`) |
| A7 | `Weave/tools/crew/crew_roster_replica.py:178-179, 222-223` | Idle for 25 s: send 4 filler bytes and re-check authorization | Keep an idle stream alive through proxies, and stop serving a subscriber whose access was revoked | Send only on change; revocation is pushed and closes the stream (see F) | ✓ |  |
| A8 | `Weave/tools/crew/crew_compact_stream.py:252-253` | Idle filler every 25 s | Keep an idle stream alive through proxies | Send only on change | ✓ |  |
| A9 | `Weave/tools/crew/weave_routes.py:93-97` | Wakes every 20 s with nothing to do | A safety net: pick up work that arrived without waking the loop | Wake only when the inbox or a worker sets the event | |  |
| A10 | `deploy/tracker-primary/local.relay.tracker-socket.plist:22-24` | SSH keepalive every 15 s, gone after 3 | Keep the tracker tunnel open and reconnect it when the Mac–Relay path dies | The Mac becomes a mesh node; the tunnel ends on `route.gone` | ✓ |  |
| A11 | `deploy/proxy-stage/relay-communication-legacy-bridge.service:11` | SSH keepalive every 10 s, gone after 3 | Keep the legacy bridge open and reconnect it when its path dies | Same; retire the bridge with the legacy path | ✓ |  |
| A12 | `vision/server/live-comms.mjs:23-24`, `vision/valence/service.mjs:18-19` | SSH keepalive every 10 s, gone after 2; 8 s connect limit | Stop showing the feed as live when the path to Miami dies; fail fast when Miami is unreachable | The Mac as a mesh node; the feed ends on `route.gone` | ✓ |  |
| A13 | `vision/install-monitor.py:70` | SSH keepalive every 30 s | Notice when the monitor installer's session to Miami dies | Same | ✓ |  |

## B. Sampling timers (polling)

| ID | Where | Clock | Intent | Proposal | K | Status |
| --- | --- | --- | --- | --- | --- | --- |
| B1 | `deploy/relay-path-watch.timer:5`, `relay-path-watch.py:31` | Checks service and TLS ingress paths every minute; 5 s probe limit | Catch a broken service or TLS ingress path on Relay before users do | Unit state changes and certificate renewals are events (systemd D-Bus, the renewal hook); probe once on deploy | |  |
| B2 | `vision/server/fleet.mjs:317-329` | `watchRelay` samples health, consumers, rentals and the fleet every 30 s | Keep health, consumer results and the Activity history current without anyone asking | Fleet from presence events; each consumer reports its own outcome as an event; rentals read on request | ✓ (fleet) |  |
| B3 | `vision/server/fleet.mjs:276-299` | Consumer follow-up "re-observe" windows (150 s recovery) | Re-check a failed consumer soon to see whether it recovered | Gone with B2: consumers report when something changes | |  |
| B4 | `vision/server/fleet.mjs:333-336` | Consumer observation is stale after 390 s | Never show an old consumer result as current | Gone with B2 | |  |
| B5 | `vision/src/main.js:22, 515-517` | Fleet page refreshes every 15 s | Keep the Fleet page current | One server-sent event stream from Vision's server; the page renders on events | |  |
| B6 | `vision/src/operations.js:518` | Activity page reloads every 15 s | Keep the Activity page current | Same stream | |  |
| B7 | `vision/src/protocol.js:286` | Protocol page refreshes every 30 s | Keep the Protocol page current | The server watches the source files and pushes changes | |  |
| B8 | `deploy/vmfactory_hub.py:751-756` | Re-checks a viewer's authorization every 30 s | Stop serving a viewer soon after its access is revoked | Revocation is an event that closes the viewer (see F) | ✓ |  |
| B9 | `vision/compare-ingress.py:37`, `vision/qualify-monitor.py:78` | Sleep-to-the-minute measurement loops | Measure ingress and monitor behavior at a steady cadence for comparison | Measure real events from their stamps; these are qualification tools, so lower priority | |  |
| B10 | `deploy/agent_notifications.py:89-91` | Sleeps until the next scheduled stop flush | Deliver queued stop notifications when they fall due | See E5 | |  |

## C. Deadlines that guess something is gone

The common replacement:
- **Sockets:** a one-shot connect plus the kernel's one-try rule for unacknowledged bytes (as in the mesh).
- **Lifetime:** each request lives exactly as long as its caller. A page that leaves, or a client whose connection closes, aborts it.
- **Results:** they arrive as events.

### C.1 Vision page (browser)

| ID | Where | Clock | Intent | Proposal | Status |
| --- | --- | --- | --- | --- | --- |
| C1 | `vision/src/main.js:332, 383, 411, 465, 487` | Request timeouts of 14, 22, 23, 55 and 35 s | Never leave the page waiting forever on a server that does not answer | Abort on navigation only; the server answers or its stream reports the failure |  |
| C2 | `vision/src/database.js:367, 394, 436` | 13, 4 and 10 s | Same | Same |  |
| C3 | `vision/src/operations.js:85, 115, 446` | 10, 55 and 10 s | Same | Same |  |
| C4 | `vision/src/member-permissions.js:39, 81`; `individual-permissions.js:39, 54` | 13–30 s | Same | Same |  |
| C5 | `vision/src/crew-records.js:7`; `assignments.js:423, 499`; `protocol.js:213` | 10–54 s | Same | Same |  |

### C.2 Vision server

| ID | Where | Clock | Intent | Proposal | K | Status |
| --- | --- | --- | --- | --- | --- | --- |
| C6 | `vision/server/fleet.mjs:159-195` | Fleet directory read: 20 s budget, 70% first attempt, 200 ms backoff | Bound how long a fleet read takes, and ride out a brief failure | Presence is pushed; no read loop | ✓ |  |
| C7 | `vision/server/fleet.mjs:353, 370, 382` | 8 s Central call; 3 s and 2 s limits on the local policy script | Never hang on Central or on a stuck local script | Caller lifetime; the local script ends on its own | |  |
| C8 | `vision/server/crew-desk.mjs:4, 65-77, 106` | Crew message: 8 s ready, 40 s overall, 8 s handshake | Report a Crew message as unavailable or unconfirmed instead of waiting forever | Send over a held connection; the outcome is its receipt event; a close is a fault with an alternate route | ✓ |  |
| C9 | `vision/server/health.mjs:31-68, 96-140, 167, 200` | Viewer stream and HTTP probes 8 s; head start timer; `vastai` 10 s | Turn a hung probe into a failed check | Services report readiness as events; on-demand probes use one-shot sockets and the caller's lifetime | |  |
| C10 | `vision/server/weave.mjs:35` | Weave stream closes after 10 s | End a stream whose upstream never answers | Ends on its own events or the page leaving | |  |
| C11 | `vision/server/account-dots.mjs:46, 78, 82` | 20 s fetch; 1 s race; catalog treated as expired after 120 s | Never block account data on a slow catalog; never show provider status that may be out of date | Catalog pushed on change; no expiry guess | |  |
| C12 | `vision/server/crew-rank.mjs:39, 83`; `directory-fields.mjs:13`; `coordination-grants.mjs:25` | 3.5–11 s | Never hang on Central | Caller lifetime; one-shot sockets | |  |
| C13 | `vision/server/permission-role.mjs:22-24`; `database-sync.mjs:36-38`; `operator.mjs:34, 43` | SSH connect 4–5 s, run 7–15 s; `ping` 2 s | Fail fast when a host is unreachable over SSH | SSH over the mesh path; the command's own end | ✓ (path) |  |
| C14 | `vision/server/fauna-probe.mjs:46`; `fauna_studio_probe.py:120, 147-148` | 10 s run; 0.5, 4, 7 and 8 s socket limits | Turn a stuck Fauna probe into a failed check with a reason | Fauna reports its stream's readiness as an event | |  |
| C15 | `vision/server/backlog-proxy.mjs:41`; `fleet-costs.mjs:22` | 4 s proxy; 18 s cost script | Never hang the backlog proxy or the cost page | Caller lifetime | |  |
| C16 | `manager/Edges.swift:533-534`; `Admission.swift:56` | Relay Manager requests 8 and 12 s | Never leave Relay Manager waiting | Bind to the view's lifetime | |  |

### C.3 Relay daemons

| ID | Where | Clock | Intent | Proposal | K | Status |
| --- | --- | --- | --- | --- | --- | --- |
| C17 | `deploy/vmfactory_hub.py:990` | 5 s total on every outbound call | Never let a stuck upstream hold a request | One-shot sockets; caller lifetime | |  |
| C18 | `deploy/quick_tasks.py:114, 140` | 25 s total | Same | Same | |  |
| C19 | `deploy/governor_connector_route.py:59` | 300 s total | Same | Same | |  |
| C20 | `deploy/chat_router.py:71-76, 720, 978` | 10 s RPC connect, 20 s socket, 65 s request | Never let a stuck RPC or upstream hold a request | Held RPC connection; results as events | |  |
| C21 | `deploy/crew_connector.py:211-212, 374` | 10–15 s connects | Fail fast when the local RPC or Relay is unreachable | One-shot connect | ✓ |  |
| C22 | `deploy/crew_delivery_receipts.py:158`; `Weave/tools/crew/crew_roster_replica.py:192-193` | 4 s and 10 s to read a request body | Drop clients that open a request and never send its body | Fixed-length registered events: read exactly the declared bytes. A declared capacity of open requests per client: past it, that client's oldest unfinished request is dropped. A client that leaves is a close | |  |
| C23 | `Weave/tools/crew/crew_roster_replica.py:174, 182, 215`; `crew_compact_stream.py:245, 258`; `deploy/studio-workers/worker.py:111` | 5–10 s limits on writes | Never let one stalled client hold up the others | The kernel's one-try rule ends a write to a dead peer. Each client gets its own queue with a declared capacity; a live client that falls past it is disconnected, and the others never wait on it | ✓ |  |
| C24 | `deploy/research_bank.py:106`; `bank_client.py:11-13`; `feedback.py:67`; `studio_installations.py:17`; `enable-bank-tools.py:25-27` | 15–20 s sockets | Never let a stuck peer hold a worker | One-shot sockets; caller lifetime | |  |
| C25 | `Weave/tools/crew/communication_daemon.py:227, 252` | 35 s RPC wait; 40 s client total | Never wait forever for an RPC reply or the hub | The RPC result is an event; a close is a fault | ✓ |  |
| C26 | `Weave/tools/crew/communication_guard.py:25-38`; `weave_learning.py:162` | 3 s and 8 s reads of the live authority | Never block messaging on a slow authority read | Authority pushed to subscribers on change | |  |
| C27 | `deploy/dots-public.caddy:30-31`; `dots-ingress-server-options.caddy:6` | Public ingress: 5 s dial, 65 s response headers, 2 s server timeout | Protect the public edge from slow or stalled clients and dead upstreams | One-shot dial upstream. For the public edge, keep a declared limit as protection against clients that open and stall, or replace it with a declared capacity per client. Decide deliberately | |  |
| C28 | `Weave/tools/project-entry/project_entry.py:47, 151, 237, 414`; `workbench.py:425` | 2–30 s on local `git` and hook commands | Keep the project-entry hook from stalling a session | Local commands end on their own; remove | |  |
| C29 | `Weave/tools/crew/task_supervision/engine.py:27` | Limit on `systemctl show` | Never hang supervision on `systemctl` | Remove; read unit state from D-Bus events | |  |

### C.4 Operator command-line tools

These guard an operator's terminal, so Ctrl-C is the event. Lower priority.

| ID | Where | Clock | Intent | Proposal | Status |
| --- | --- | --- | --- | --- | --- |
| C30 | `cli/relay_handoff.py:294-296, 372, 400` | SSH connect 10 s; 30 s runs | Never leave the operator's terminal hanging | Mesh path; the operator's Ctrl-C |  |
| C31 | `cli/api.py:122`; `hosted.py:43`; `rentals.py:28, 33` | 15–540 s | Same | Same |  |
| C32 | `cli/auth.py:105, 127-132`; `local_codex.py:88-93`; `mobile.py:229` | 1–15 s | Same | Same |  |
| C33 | `cli/aws_ec2.py:21, 70`; `desk_package.py:123`; `deploy/sync-chat-devices.py:85`; `deploy/create-hosted-agents.py:43-71` | 1–45 s | Same | Same |  |

## D. Retry with backoff

| ID | Where | Clock | Intent | Proposal | K | Status |
| --- | --- | --- | --- | --- | --- | --- |
| D1 | `Weave/tools/crew/communication_daemon.py:288` | Reconnect after a sleep, doubling to 30 s | Reconnect after a failure without hammering the hub | Reconnect when the hub is back: its connect, or a `route.up` notice | ✓ |  |
| D2 | `deploy/crew_connector.py:304, 413` | Reconnect after a sleep, doubling to 15 s | Same | Same | ✓ |  |
| D3 | `vision/server/fleet.mjs:166, 195` | Directory read retry after 200 ms | Ride out a brief directory failure | Gone with C6 | ✓ |  |
| D4 | `deploy/agent_notifications.py:101-102` | Push delivery retried up to 6 attempts | Get a push through when the provider is briefly unavailable | The push provider's reply is the event; retry when the device next registers or the provider says to | |  |

## E. Uncertain outcomes and timed guesses about intent

| ID | Where | Clock | Intent | Proposal | Status |
| --- | --- | --- | --- | --- | --- |
| E1 | `deploy/vmfactory_hub.py:866-873` | After 30 s, answers 504 "Delivery could not be confirmed" | Never hold a viewer's request forever when the publisher never replies, and never send native input twice | The publisher's reply or its connection's close ends the request. A close after the send is a fault, and the request takes the declared alternate publisher once, as in Weave |  |
| E2 | `deploy/chat_router.py:111` | "Native request outcome unknown" | Report a native request whose reply never came, without replaying it | Same rule: fault and alternate route, or break loudly |  |
| E3 | `deploy/crew_connector.py:273, 342` | "Load request expired before dispatch"; "Loading could not be confirmed" after 24 s | Never dispatch a load that has gone stale; report a load that was never confirmed | The load's receipt is an event; with no receipt and a closed route, fault and alternate |  |
| E4 | `Weave/tools/crew/task_supervision/coordinator_delivery.py:107-118` | Stop grace: hold a stop notice for a grace period in case the owner resumes; "resumed" means activity in the last 5 s | Spare the owner a stop notice when they are about to resume | Deliver the stop notice at once. If the owner resumes, that publication is the event that supersedes it |  |
| E5 | `deploy/agent_notifications.py:89-101` | Flushes stops on a schedule; a push more than an hour old is expired | Batch stop notifications, and never deliver an outdated alert | Send on the stop event; if a stale push must never arrive, declare its lifetime in the event itself |  |
| E6 | `Weave/tools/crew/communication_daemon.py` (native input) | Native input is never replayed: an unknown outcome stays uncertain | Never type the same input into a model session twice | Native input carries its event ID and the session's hook rejects a repeat; then the Weave rule applies: fault and alternate |  |

## F. Authorization on a timer

| ID | Where | Clock | Intent | Proposal | K | Status |
| --- | --- | --- | --- | --- | --- | --- |
| F1 | `Weave/tools/crew/crew_roster_replica.py:179, 223` | Re-authorizes every 25 s of idle | Cut off a subscriber soon after its access is revoked | The authority pushes revocation; the stream closes on it | ✓ |  |
| F2 | `deploy/vmfactory_hub.py:751-756` | Re-authorizes viewers every 30 s | Cut off a viewer soon after its access is revoked | Same | ✓ |  |
| F3 | `Weave/tools/crew/communication_guard.py:169`; `vision/server/fleet.mjs:386` | Policy treated as expired when its verification is old | Refuse to act on policy that may no longer be current | Keep `validUntil` as a declared lifetime set by the authority; renew by pushing the next revision before it lapses |  |

## G. Lock waits

Proposal for all of these: one writer per database, owned by one daemon, with WAL. Others send it write events and read without waiting. Busy timeouts go to zero, and a read that meets a lock retries on the next commit event (as `live-comms.py` now does).

| ID | Where | Clock | Intent | Status |
| --- | --- | --- | --- | --- |
| G1 | `Weave/tools/crew/communication_daemon.py:15, 213` | Busy timeout 3 s | Avoid failing when another process briefly holds the database lock |  |
| G2 | `Weave/tools/crew/weave_routes.py:15`; `weave_runtime.py:104`; `weave_learning.py:39`; `communication_guard.py:227` | 2–10 s | Same |  |
| G3 | `vision/server/activity.mjs:12`; `database-sync.mjs:13` | 2 s | Same |  |
| G4 | `deploy/crew_director.py:95`; `crew_skills.py:56`; `studio-workers/registry.py:13`; `worker.py:18`; `tracker-mirror/sync.py:55`; `tracker-primary/snapshot.py:14, 28`; `proxy-stage/readers.py:21`; `cli/relay_handoff.py:46`; `cli/retire_servers.py:116`; `Weave/tools/project-entry/project_entry.py:58` | 2–15 s | Same |  |

## H. Keep: declared lifetimes and rhythms

These are not guesses. Each is a lifetime declared in advance and known to everyone involved.

| Where | What |
| --- | --- |
| `deploy/chat_router.py:525-535` | Invitation codes live 600 s |
| `cli/mobile.py:191-198` | Pairing codes live 120 s, 5 attempts |
| `deploy/device_dot_scope.py:70-118` | Owner leases carry `expiresAt` |
| `vision/server/permission-matrix.py:67` | Grants carry `expiresAt` |
| `deploy/crew_delivery_receipts.py:38-127` | Receipt retention |
| `deploy/install_enrollment.py:147` | Pending installations expire |
| `cli/mobile.py:122-124` | Cached client lives 240 s. Confirm this is a declared lifetime, not a freshness guess |
| `deploy/mesh/oneshot_*.go` | The kernel's one-shot rules |
| Valence `host/dns-wire.m` | DNS retries: the DNS protocol fixes them |

## I. Keep: on-screen and shutdown timers

These are not about anything being gone.

- `vision/src/crew-card.js:48` (180 ms input debounce), `record-ui.js:21` (label resets after 1.8 s), `operations.js:505` (releases a download URL), `network-scene.js:86` (idle animation frame).
- `vision/src/topology.js:487` re-renders as activity ages, for the "observed in the last N s" label. Showing the event's own time would remove it.
- `TimeoutStopSec=8` (`deploy/dots-vmfactory.service:13`, `proxy-stage/relay-communication.service:17`), `shutdown_timeout=2` (`vmfactory_hub.py:1028`, `relay-communication-main.py:7`), `TimeoutStartSec=20s` (`relay-path-watch.service:8`). These are a service manager's bound on stopping. Keep them as declared bounds, and make the daemons exit promptly on SIGTERM so the bound never fires.
- Valence's Node timers, `socket.setTimeout` and `AbortSignal.timeout` are Node's API surface: kept, and discouraged for services.

## Order

1. **The keystone (A, most of C, D1–D3, F1–F2):** fleet servers and the Mac become mesh peers; presence is binding.
2. **E1–E6:** every uncertain outcome becomes a fault with an alternate route, or breaks loudly.
3. **B5–B7 and C1–C5:** one event stream from Vision's server to the page replaces page polling and page deadlines.
4. **B1–B4, C9, C14:** services report their own readiness and outcomes as events; probes are only on demand.
5. **G:** one writer per database.
6. **C27:** decide the public edge's limits deliberately.
7. **C30–C33:** operator tools last.
