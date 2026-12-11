# Direct daemon events

Build the mesh with Go 1.24 or later from the Relay checkout.

```sh
GO111MODULE=off go build -o /tmp/relay-mesh ./deploy/mesh
GO111MODULE=off go test -race ./deploy/mesh
```

The mesh is daemons bound to sockets, sending events. It never polls and never waits on a clock.

## Binding

Each daemon connects to every peer in its `peers` map, and every member it learns (see Joining), once, and holds the connection. A peer that is not running yet connects to us when it starts, and that connection is the event that makes us connect back. One reader per connection hears every reply, and the connection closing, the moment it happens. All peers exchange notices; actions need the allowlists below.

## Joining

A node joins the mesh with a certificate and one member's address. Nothing is edited on any other node: the join is an event, and the members learn the node from it.

1. **Name.** The node's name is its mesh identity: lower case, digits and hyphens (`fable-miami`, `mac`). Crew frames name the node they run on by this name.
2. **Key and certificate.** On the new node, `relay-mesh -config-dir DIR -csr NAME` creates `key.pem` there and prints a certificate request. The key never leaves the node. The mesh certificate authority signs the request for NAME; today that is the operator's Mac (`~/.local/share/relay-mesh/ca.key`), and the role belongs to the Authority cohort when it exists. Put the signed `cert.pem` and the mesh `ca.pem` in DIR beside the key. A certificate the mesh authority signed is the admission: a member accepts any node it names.
3. **Configuration.** `config.json` in DIR names the node (`id`), where it listens (`bind`), where members reach it if that differs (`advertise`, for example a public address in front of a private bind), and at least one member it can reach (`peers`). A node that cannot be reached, behind a router, sets `"connect_out": true` and no `bind`.
4. **Start.** The node connects to the members it knows. On each link that comes up it announces itself once: a `route.notice` with `"state": "joined"`, its name and its advertised address (empty for a connect-out node).
5. **The join spreads.** A member that hears a join learns the node, keeps it in `learned.json` in its configuration directory, and passes the join to every other member. Passing on stops where nothing changed, so each member hears it once. A member that learns an address connects to it.
6. **Introductions.** The member the node announced itself to tells it where every other member is reached, as joins of their own. The node connects to each, and the mesh is whole.
7. **Connecting out only.** Members never dial a node with no address. The node opens a second connection to each member (`relay-mesh-reverse/1`) on which the roles turn: the member sends and the node answers. When that connection closes the node redials once; if the member is gone, the next event saying it is up (its link back, or a notice from another member) brings the connection back.

The operator's `peers` map still wins over anything learned: a configured address is the one dialed. Leaving is not built yet; a node that stops is a route found gone, and stays learned.

## Events and allowlists

On the originating node, add `"events": {"send_to": ["worker"]}` to its mesh configuration. On the receiving node, add `"events": {"receive_from": ["origin"]}`. Use the exact certificate names already in the mesh peer maps. A peer outside `receive_from` that asks for an action gets the disposition `not_allowed`.

Declare an alternate route for a peer with `"alternates": {"worker": "198.51.100.27:7443"}`: a second address that presents the same certificate name. With no alternate, a send whose outcome is unknown breaks the route.

Place the artifact under the receiver’s configuration directory at `artifacts/<sha256>`. The directory is private to the daemon. The artifact must be a regular file no larger than 16 KiB, the same ceiling as a Valence request body. A larger one is refused: the result’s disposition is `refused`. Run the command as the originating daemon’s user with a fresh event UUID.

```sh
/tmp/relay-mesh -config-dir /var/lib/relay-mesh -event-to worker -event-id "$event_id" -sha256 "$digest"
```

The receiver verifies the content and stores the correlated action result under `event-receipts/` before replying. A successful verification exits zero.

## Crew events, direct

Crew daemons talk to each other directly (`crew.event-system/1`), and the mesh carries them. A node runs one or more crew daemons, each serving one or more exact endpoints (crew, session, account). A crew daemon hands a Weave frame to its local mesh node through the control socket; the mesh carries it to the node named by the frame's recipient server, which hands it to the daemon serving the recipient endpoint over that endpoint's Unix socket. The daemon's `accept()` is the receipt and returns on the same link. Each call is one attempt on one route (`"route": "primary"` or `"alternate"`); Weave's outbox owns what happens next. Every frame a daemon sends is also logged at the declared log holder (`crew.log`), which appends it once per event ID with fsync and acknowledges the commit. Delivery never waits on logging.

```json
"crew": {"daemons": "/var/lib/crew/mesh", "registry": "/etc/relay-mesh/crew-registry.json", "log_holder": "<node>"}
```

The log holder adds `"log_file": "crew-log.jsonl"`. The registry lists the kinds registered in Weave's catalog (`python3 tools/crew/mesh_transport.py registry` in Weave); the mesh refuses any other kind, and any frame over the registry's size. The mesh vouches only for servers: a frame's sender server must be the node that carried it, and its recipient server the node it reached. Crew, session and account remain Weave's to check. Each daemon binds one socket per endpoint it serves in the `daemons` directory, named by the first 32 hex digits of SHA-256 over crew, session and account separated by NUL (Weave's `inbox_path`). A socket that exists is a daemon that is present; no registry is kept. An endpoint with no socket answers `no_crew_daemon`: the event certainly did not arrive and stays pending until its daemon appears. Keep the directory path short: Unix socket paths are limited to about 100 bytes.

## Wakeable endpoints and roles that must be held

A member daemon hands an event to its session only when the session is loaded and idle; an unloaded session is not
woken. An endpoint registered as wakeable is different: an event for it whose session is not loaded makes its daemon
resume the registered thread (`thread/resume`), and the session's resumed status lets the event go in. Only members of
a role are wakeable; every other member keeps the never-wake behaviour. The connector declares them in its `mesh`
configuration:

```json
"roles": {"velvet-task-master": {"keeper": "127.0.0.1:49863", "keeperCrew": "velvet",
                                 "members": ["velvet-task-master-secondary", "velvet-task-master-backup-1"]}}
```

A role must always have at least one present, wakeable holder (Jay, 2026-12-07: "There always must be a wakeable task
master, and the event system must enforce this"). Weave's `role_keeper.py` enforces it. The role's keeper (for Velvet's
Task Master, the Velvet daemon) holds one connection per member daemon (`POST /api/roles/hold`, a JSON-lines stream,
here through the mesh forward to Velvet). The connection is the presence: it opens when the daemon can wake the session
(its Codex daemon is reachable) and carries the session's status as Codex reports it; its close is the moment the member
is gone. A session that is idle, active or not loaded holds the role; one waiting on an approval or a question does not.

- Refused: a member leaving the role (`crew_event.py leave CREW`) or being unregistered while it is the last holder.
  The keeper answers `RoleRefused` and records the refusal.
- The moment the last holder is lost, the keeper writes the role's state (`role.json` beside the keeper's state; Velvet
  shows it as Task Master coverage) and sends every registered member an `event_created` wake on `role/<role>`. The
  member's daemon resumes the session, takes the role again, and types nothing into the session.
- When a wakeable endpoint's session takes an event its keeper sent, the daemon sends the keeper an `event_created`
  observation `{"handed": id, "turn": turn}`.
- A keeper's message for the session (Velvet's private chat) may be longer than one event: it goes as parts
  `{"message": key, "part": i, "parts": n, "text": chunk}` with IDs `message:<key>:<i>`. The daemon hands the whole text
  in as one turn when the last part is here. When that turn ends, its final answer goes back to the keeper as its own
  events `{"answered": id, "status": "answered"|"interrupted", "turn": turn, "part": i, "parts": n, "text": chunk}`:
  answered only when the turn completed with that message as its one input and exactly one final answer.

A daemon re-sends an event whose recipient answered `no_crew_daemon` only on an event that says it may be back: the mesh
reporting a route up or gone (a change in `status.json`'s links, not every rewrite: each stamped run rewrites it), or
`retry()` (a role member's hold arriving). Otherwise an absent recipient on a live node would make its sender loop.

## Roles, not hosts

A daemon reaches another machine's service by the role that machine holds, through the mesh, never by host name or address. The role is the mesh name (`edge-node-arm` is the Miami server's role, held by Felix since 2026-12-06); when the role moves, the new holder joins under that name and announces its address, and nothing on the callers changes. The first such service is the crew register (`crew-register`, FMVision `tools/crew/crew_register_service.py`): a publisher follower holds its stream and is sent the roster and its grant on every change. A daemon that cannot do its job writes that state the moment it changes, where the operator's app shows it.

## Forwarding

A daemon can reach a peer's service over the mesh instead of a public edge. The serving node declares what it offers, as loopback addresses only; the using node declares a loopback port that leads to it:

```json
"services": {"hub": {"address": "127.0.0.1:18770", "peers": ["fable-miami"]}}
"forwards": [{"listen": "127.0.0.1:18770", "peer": "edge-node-arm", "service": "hub"}]
```

Omit `peers` to offer a service to every mesh peer. The daemon on top connects to its local port as if the service were local. Each forwarded connection is its own TLS connection on the mesh port (protocol `relay-mesh-stream/1`), so the kernel's flow control and one-try rule apply to it. An end passes through as a half-close. When the mesh finds the peer gone, every stream with it closes at that moment, on both sides, and the daemon reconnects on the route's return. A node holds at most 512 forwarded connections, declared (`forward.capacity` overrides it). `status.json` lists the services, the forwards and the open count under `forward`. A node with every forwarded connection held refuses the next: that refusal is the full event, told once per full spell — logged, recorded as a fault (`forward-full:<direction>:<service>`), published as `forward.full_since` and `forward.refused`, and handed to the declared hearer `forward.heard` (a command; `{event}` in its arguments becomes the event's JSON). The first release after it is logged and published as room again. A service that holds a stream must hear its reader's end itself: the mesh passes the end on as a half-close, and a stream whose service only writes on a change is otherwise held until that change.

## Stamps

A real event clocks itself. Each daemon stamps an event on the way in and out. The reply carries the receiver’s `residence_us`; the sender reports its own round trip as `request_us` and the difference as `wire_us`. `action_us` is the artifact check inside the residence. Each link in `status.json` keeps the wire times of its last 100 runs (`samples`, `p50_us`, `p95_us`, `p99_us`) and when the last one ran (`last_run`). A route nobody used has no figures.

## Gone, just in time

A route is found gone by the send that needs it: its connection closes, its connect is refused, or its bytes go unacknowledged. The kernel gives up after one try: a connect is one SYN (macOS: a single SYN answered within a second; Linux: its minimum, one retransmission), and bytes unacknowledged for a second end the connection (Windows: one second for both). There is no deadline on a reply. A route nobody uses is not checked: nothing can be lost on it.

The daemon that finds a route gone, or up again, tells every other peer as a notice carrying its own link report. `status.json` lists each gone route with the nodes that report it.

## Unknown outcomes

An exchange that ends without a reply after the event was sent is an unknown outcome. The sender records an `unknown-send` fault and sends the same event once over the alternate route. The receiver acts on an event ID once. A repeat gets the stored receipt with `"repeat": true`, and the receiver records a `repeat:artifact.verify` fault naming the sender. The sender records `repeat:artifact.result` naming the receiver and the route. A repeat should not happen, so these faults are what a routing check reads. The route that confirmed carries the next event.

If no route confirms an event that was sent, the destination is broken. Events trigger next events (Jay, 2026-12-08): the breakage is itself an event, and the route's return is the next one. When the mesh reports the destination's route up again, the sender sends the same event ID again, with that link report as the evidence; the receiver acts on each ID once and answers a repeat with its receipt. An operator restore stays available for a route that returns without a link change.

```sh
/tmp/relay-mesh -config-dir /var/lib/relay-mesh -route-restore worker -evidence "Reply path through the Miami switch repaired"
```

An event that never left (every route refused the connect) is certain, not broken: the command reports `peer_unavailable`. The same holds before the mesh: a daemon that cannot reach its own node's control socket (the mesh stopped or restarting) has handed nothing over, so the event stays pending for the route's return; it is not unknown.

Faults are appended to `event-faults.jsonl` in the configuration directory. `status.json` carries their count and any broken destinations under `events`.

## Stuck peers (protocol rule; not built)

A peer that takes events and does not answer is stuck because it cannot carry its workload. That may not be its fault, and it does not make anyone patient. The protocol is:

- Nothing waits on an event. A sender sends and keeps working; the receipt arrives later as its own event.
- Time is event time, not a clock. A peer declares ahead how many events it can hold unanswered, and the event that exceeds it is the moment it is unhealthy.
- An authority that knows A sent to B marks B unhealthy at once and swaps in B+, declared ahead in B’s route record. Senders keep addressing B; the routing does not change from where they stand. B’s unanswered events go to B+ under the same IDs, and a late answer from B is evidence only.

How B+ shares B’s receipts is a Relay protocol decision still to be made. Until the authority exists the mesh has none: an event to a stuck peer waits for its reply, and today the sender’s exchange blocks.

## Authority (role; not built)

The protocol has an Authority role: whoever knows that A sent to B, marks B unhealthy, and swaps in B+. The working position is that the Authority is a cohort, not a central authority. Its membership, how the cohort agrees, and what it holds are open Relay protocol decisions that need careful thought.

## Doctor (role; not built)

The protocol has a Doctor role: it tends the peer the Authority took out of service. A stuck peer may not be at fault, so the Doctor finds out why it could not carry its workload and returns it to service. Who the Doctor is, what it may do to a peer, and how a treated peer comes back are open Relay protocol decisions. The plan to build self-hosted doctors is in [DOCTOR-PLAN.md](DOCTOR-PLAN.md).

## Status

`status.json` is written on events: a route found up or gone, a stamped run, a peer’s notice, a fault or a break. It names the daemon that wrote it with `pid` and, on Linux, the process `start` time. A reader learns that the daemon has exited from the kernel (a pidfd), not from the file’s age. A clean exit removes the file.

## Rollout

Before restarting a node whose configuration changed, run `relay-mesh -check -config-dir DIR` as the mesh user: it builds the node exactly as a start would and stops, so a mistake is found there and not by a crash loop. A service or forward may name a member the node only learns from a join; it opens once that member is known.

Nodes of the earlier version still probe on a timer. This version answers their probes and asks nothing; delete that responder once every node runs this one. Receivers still answer `artifact.result.read` lookups from senders of the earlier version. This version resends the event instead.

Connections in their TLS handshake have no deadline. A declared capacity of 64 bounds them; a node at capacity closes new connections until one finishes.

## Exercise

Run the isolated verification-to-preview exercise with `GO111MODULE=off go run ./deploy/mesh -preview-lab`. It uses a temporary CA, a primary and an alternate loopback route, and a fixed sample artifact. Add `-lab-recover` to close the primary route after the receiver commits, removing the receiver’s stored artifact at the same moment: the alternate route can only pass on the stored receipt. The Network page’s **Verification to preview** panel uses those same two paths.
