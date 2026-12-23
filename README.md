# Synapse

**Events, not time.** A clock-free, event-driven mesh protocol and Go reference daemon (`deploy/mesh/`).

## Core Principle

Nothing waits on a clock to decide that something is gone, late, or done:
- **Held bindings:** Daemons hold direct links and emit events; route failure is detected just-in-time on send rather than by polling heartbeats.
- **Self-timing events:** Events stamp arrival and departure directly; no background probe loops.
- **Delivery ACK ≠ Action Result:** Every final state emits a successor event.

## Key Files

- [`CLOCK-PURGE.md`](CLOCK-PURGE.md) — Architectural rule and clock-elimination design.
- [`deploy/mesh/EVENTS.md`](deploy/mesh/EVENTS.md) — Event mesh join, forwarding, and route-gone protocol specification.
- [`deploy/mesh/`](deploy/mesh/) — Reference Go mesh daemon (`main.go`, `events.go`, `links.go`, `forward.go`, `crew.go`, platform one-shot socket wrappers).
- [`protocols/director/`](protocols/director/) — Coordination operating agreement and role schema.

## License

Licensed under the [MIT License](LICENSE). Copyright (c) 2025–2026 Joshua Kornreich.
