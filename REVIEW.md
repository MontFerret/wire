# Reviewing changes

## Review the change

- Inspect the complete diff, including new and generated files. For docs-only
  changes, check links, anchors, command examples, and `git diff --check`.
- For behavior changes, inspect ownership, compatibility, failure paths, and the
  tests that exercise the touched contract. Fix material findings and rerun
  checks affected by the fix.
- Use a fresh independent review when compatibility, lifecycle, security, or
  unresolved uncertainty makes a change material. Use the trusted base's
  policy for that review. Carry forward unresolved findings and reassess the
  scope and evidence after about three unresolved review rounds.

## Checks by risk

- **Protocol and trust.** Check protobuf and handshake compatibility, explicit
  limits, authorization, and host isolation against the [protocol](docs/protocol.md)
  and [security model](docs/security.md).
- **Owned resources and inspection.** Trace cancellation, disconnect, bounded
  access, stop-scoped references, and cleanup across client and server. Choose
  spy, native Ferret, or 386 coverage according to the affected boundary.

## Report evidence

Record the candidate revision, review policy revision when applicable, affected
contract, exact commands and environment, and the observed outcomes. Separate
passes, failures, empty selections, skips, blocked checks, and checks that did
not run. A successful package exit cannot prove that a named test ran. For
significant performance changes, include comparable baseline and candidate
measurements. Follow the [local verification guide](docs/development.md#verification).

## Detailed implementation checklist

After implementation and initial validation, inspect the complete final diff.
This is a second-pass review, not a statement that tests passed.

### Correctness

Check incomplete request handling, invalid state transitions, incorrect error
mapping, stale IDs, malformed inputs, unsupported codecs, cancellation, and
terminal event ordering.

### Lifecycle and concurrency

Check goroutine leaks, retained resources, missing cancellation, unsafe
`WaitGroup` use, lock ordering, deadlocks, races, blocked producers, watcher-slot
release, and shutdown ordering.

### Architecture and API

Check for runtime semantics duplicated in Wire, transport details leaking into
domain APIs, DAP/LSP concerns entering Wire, host runtime construction leaking
into Wire, unnecessary protobuf contamination of the client facade, and
unnecessary exported APIs.

### Security

Check unintended listener exposure, missing limits, unbounded client-controlled
allocation, information leakage, trust of client-controlled ownership, panic
sanitization, and host runtime policy bypasses.

### Protocol compatibility

Check field-number or name reuse, incompatible field changes, accidental RPC
changes, missing reservations, generated/source drift, and an incorrect Buf
comparison base.

### Organization and scope

Check unnecessary abstractions, generic helper files, inconsistent ownership,
fragmented related types, overloaded files, comment wallpaper, temporary code,
debugging artifacts, unrelated edits, and scope expansion.

When review finds a meaningful issue, fix it and rerun every affected command.
Do not use self-review to justify speculative redesign or unrelated cleanup.
