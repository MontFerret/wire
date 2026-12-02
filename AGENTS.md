# AGENTS.md

Wire exposes a host's configured Universal API runtime over a security-sensitive
RPC boundary. Preserve the host's ownership of runtime configuration and the
Universal API's ownership of portable behavior. Keep editor protocol semantics
in their adapters.

- Read the [architecture](docs/architecture.md) and [client handle
  contracts](docs/client.md) for dependency direction, admission, locking,
  cancellation, and resource ownership.
- Read the [protocol](docs/protocol.md) and [security model](docs/security.md)
  before touching compatibility, authorization, negotiation, limits, or framing.
  Protobuf source and the Buf configuration own generated bindings. Regenerate
  them from their inputs.
- Follow [handwritten Go rules](docs/development.md#go-type-and-file-structure)
  and [verification](docs/development.md#verification) for focused, native
  Ferret, compatibility, and 386 checks. Use `go.mod`, `Makefile`, and
  [CI](.github/workflows/ci.yml) for current versions and commands.
- Use [REVIEW.md](REVIEW.md) to review the complete diff and record results.

Keep changes with the owning package. Exercise touched contracts at the
appropriate boundary and rerun checks affected by review fixes.
