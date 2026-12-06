# Plan: self-hosted doctors

Status: planned, not built. This plan follows the stuck-peer rule, the Authority role and the Doctor role in [EVENTS.md](EVENTS.md).

## What we will build

Every host runs its own doctor: a doctor daemon or similar, beside the daemons it treats. When the Authority takes a peer out of service, the peer’s own doctor is called to it. The doctor has local reach that no remote peer has: the process, its resources, its logs and its queue.

For each call the doctor ends in exactly one of four outcomes, and each outcome is an event to the Authority:

| Outcome | Event | What it carries |
| --- | --- | --- |
| a) Diagnose | `doctor.diagnosis` | What is wrong and the evidence for it. Every call starts here. |
| b) Repair automatically, and report it | `doctor.repaired` | The diagnosis, the treatment applied, and evidence that the peer can carry its declared workload again. |
| c) Cannot repair; needs assistance | `doctor.assistance_needed` | The diagnosis, what was tried, and what help it needs. |
| d) Dead | `doctor.dead` | The diagnosis and why the peer cannot return. The Authority retires it: B+ keeps the role and a new standby is declared. |

## Principles

- **Called by an event, never on a schedule.** The doctor does not poll or run health checks. The Authority marking a peer unhealthy is what calls it.
- **Off the hot path.** The doctor is reached by a request that is not optimized, so that it does not keep another port open. Events never pass through it, and it holds no connections between calls.
- **Treatments are declared ahead.** The doctor applies only treatments listed for the role in advance, each with what it may touch and how its success is shown. Anything not listed is outcome c.
- **Every outcome is an event and is recorded.** A repair is reported, never silent. A treated peer comes back through the Authority, not on its own.
- **No clocks.** A diagnosis or a treatment ends by its own result. A doctor that cannot be reached is found just in time, by the call itself, and that is evidence for the Authority.

## Reaching the doctor without another held port

To be decided. The doctor must be reachable when the peer’s own daemon is the thing that is stuck, so the path cannot depend on that daemon. Candidates:

1. **Activation on demand.** The host’s service manager holds the socket and starts the doctor only when a request arrives (systemd socket activation, launchd on macOS). No doctor process runs between calls, but the service manager keeps the port.
2. **A protocol name on the mesh port.** The mesh listener recognizes a separate ALPN, such as `relay-doctor/1`, and passes the connection to the doctor over a local Unix socket. There is no extra port, but the path depends on the mesh daemon accepting the connection.
3. **The host’s control plane.** The doctor is reached through the provider’s or operating system’s own management channel. There is no port of ours at all; this is the slowest path and it differs by provider.

The first option survives a stuck mesh daemon; the second does not.

## Open decisions

- How the doctor is reached (above).
- What the doctor may do to a peer, per role: the treatment registry and its limits.
- Who receives `doctor.assistance_needed`: the Authority cohort, the operator, or a Crew role.
- How a repaired peer returns: as B again, or as the new standby behind B+.
- What the Authority does when the doctor cannot be reached at all.
- Who treats a doctor that is itself stuck.
- The event schemas and their registration.

## Steps

1. Register the four doctor events (fixed-length, like every mesh event) and add the doctor to the route record’s declared roles.
2. A read-only doctor that answers a call with `doctor.diagnosis` only.
3. The treatment registry and automatic repair, reporting `doctor.repaired` or `doctor.assistance_needed`.
4. `doctor.dead`, and the Authority acting on all four outcomes.
5. An exercise in the isolated harness: a receiver that cannot carry its workload, diagnosed and repaired; one that cannot be repaired; one that is dead.
