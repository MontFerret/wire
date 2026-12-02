# Development guidance

Paths and commands in this guide are relative to the repository root.

## Verification

Run from the repository root. Use `go.mod` and the [CI workflow](../.github/workflows/ci.yml)
for supported Go versions. The hosted integration fixtures need local
transport access. Race checks also need a supported Go race toolchain.

| Scope | Existing checks |
| --- | --- |
| Focused debugger RPC | `go test -count=1 -v ./test/integration -run '^TestVariablePageRoundTrip$'` |
| Ordinary pre-PR | `make test` for the root module. Run `make test-ferret` when changing native Ferret behavior or dependencies. |
| Transport, lifecycle, or cross-runtime compatibility | Use `make test-race` and `make test-ferret-race` where relevant. The [spy integration](../test/integration/README.md) and [native Ferret](../test/ferret/README.md) suites cover different boundaries. |
| Protocol or generated bindings | Use `make proto-lint`, generation and drift checks, and `make proto-breaking` against the actual fetched base. Follow [generated-code guidance](#generated-code). |
| Integer widths and debugger paging | Use `make test-inspection-386` on a Linux host capable of executing 386 binaries. Record the named cases that actually ran. |
| Broad or release-facing qualification | Follow the actual CI jobs for format, module tidiness, vet, build, race, and protocol checks. |

Use `-json` in place of `-v` for named-test events. Confirm the selected case ran
and passed. Root Go package patterns exclude the standalone `test/ferret`
module. The lint and format targets can install their pinned tool when absent.
See [tests and validation](#tests-and-validation) for exact target behavior
and [API #5](https://github.com/MontFerret/api/issues/5) for compatibility qualification.

## Sources of truth

Use the most direct repository authority for facts that can change:

* `go.mod` owns the module path, minimum Go version, and Unified API dependency.
* `Makefile` owns canonical development commands and pinned tool invocations.
* Protobuf sources under `proto/ferret/wire/v1` own Wire protocol semantics.
* `buf.yaml` owns protobuf lint and breaking-change policy.
* `buf.gen.yaml` owns protobuf inputs, generator versions, and output layout.
* Generated protobuf and gRPC bindings under `gen/ferret/wire/v1` are derived
  artifacts only.
* `.github/workflows/ci.yml` owns repository CI coverage and tested platforms.
* Current handwritten code and tests own implementation behavior.
* Documentation under `docs/` owns detailed architecture, design, lifecycle,
  protocol, and security documentation.
* `README.md` owns the user-facing overview, setup, examples, and development
  entry points.

The current module is `github.com/MontFerret/wire`, uses Go 1.25, and adapts the
Unified API dependency declared in `go.mod`. Verify these values rather than
copying them into implementation logic.

When generated bindings disagree with protobuf source, protobuf source is
authoritative. When descriptive documentation disagrees with current source or
tests, verify the intended contract and correct the stale documentation.

## Architecture

Architecture and design documentation lives under [docs/](.). Read
[Wire Architecture](architecture.md) before changing boundaries, protocol
semantics, lifecycle, concurrency, limits, or security, and update it with
affected contracts. Read [Client Handles](client.md) before changing the
handwritten client resource model.

Keep detailed rationale in the owning architecture or protocol guide. Start in the
layer that owns the requested behavior, preserve the dependency direction from
runtime implementations through the Unified API and Wire to consumers, and do
not move DAP, LSP, transport, or
host-configuration semantics into Wire for convenience.

Use `server/internal/panicboundary` only around calls into externally supplied
Unified API implementations. Never use it to contain panics from Wire-owned code. A
contained implementation panic is not a normal API error, and a stateful
runtime resource whose operation panics must not be reused unless its owner can
prove that reuse is safe.

Connection-scoped resource stores own lookup and quota accounting. Plans and
sessions own descendant creation and release; Connection remains the logical
lifetime boundary. Keep admission and parent links under the store mutex, and
never hold a resource-state lock while acquiring it. Hosted calls and cleanup
waits run outside the store lock. See the architecture document for details.

The server accepts `api.Runtime` directly and owns its optional `RuntimeIdentity`
configuration type. Do not reintroduce runtime aliases, operation managers,
controller facades, or dependency-carrying context wrappers.

## Generated code

Protobuf definitions and Buf configuration are source. Files under
`gen/ferret/wire/v1` are derived output and exempt from handwritten style rules.
Never hand-edit generated protobuf or gRPC code.

When generator inputs change:

1. run `make generate`;
2. inspect the complete generated diff;
3. commit source and generated changes together;
4. run `make check-generate`.

Generated changes without corresponding protobuf or generation-configuration
changes are suspicious and require explanation.

## Client and public APIs

The `server` package, the `client` package, the shared `pkg/execution`,
`pkg/debugger`, and `pkg/failure` packages, and the versioned protobuf service
are API-sensitive. The module root intentionally has no Go compatibility
package. Follow [Client Handles](client.md) for the API adapter ownership and
lifecycle contract.

Export only externally required symbols, keep logical connection and resource
IDs private in the handwritten client, add contract-focused comments, and
preserve encoded-output, host-runtime, listener, and caller-owned transport
boundaries. Call out intentional protocol or public API changes and cover their
edge behavior with tests.

## Go type and file structure

These rules are mandatory for handwritten Go code:

* Prefer one grouped `type ( ... )` declaration for related package-level types.
* Group structs, interfaces, aliases, and named primitive types when they form a
  cohesive responsibility.
* Within `server/internal/core`, keep one principal stateful type and all of its
  methods in one file. If that file becomes unreasonable, extract a real
  state-owning collaborator rather than a method-category file.
* Cohesive value, option, snapshot, and watcher types may remain grouped with
  their principal type or in their own domain-focused file.
* Keep related lifecycle or protocol-adaptation types together when proximity
  improves understanding.
* Outside `server/internal/core`, split files by cohesive responsibility when
  that improves ownership and navigation.
* Avoid overloaded files that combine unrelated responsibilities.
* Do not create `helpers.go`, `utils.go`, or similar dumping grounds.

Generated code is exempt.

## Function and method ownership

These rules are mandatory for handwritten Go code:

* Organize files around cohesive responsibilities rather than individual types.
* Keep methods close to the state and lifecycle they own.
* Constructors may live beside the types they construct.
* A type-centered file must not mix in unrelated package-level functions.
* In `server/internal/core`, do not split a principal type's methods into
  lifecycle, command, inspection, event, or other category files.
* If behavior belongs to a connection, plan, execution, debug session, watcher,
  server, or client lifecycle, prefer a method on that owner.
* Do not introduce manager or facade types whose methods only forward to the
  real operation owner. Components must own their use cases directly.
* Move genuinely package-level behavior into a predictably named,
  responsibility-focused file.
* Do not create arbitrary collections of small helper functions.

## Go control-flow spacing

These rules are mandatory for handwritten Go code. Blank lines separate logical
units and make control transfer visible.

### Producer and immediate check

A declaration, assignment, lookup, call, assertion, or parse operation stays
adjacent to the `if` that immediately validates or consumes it:

```go
response, err := stream.Recv()
if err != nil {
	return err
}

session, ok := sessions[id]
if !ok {
	return ErrNotFound
}
```

Do not insert a blank line between the producer and its immediate check. If the
producer/check unit follows separate logic, add a blank line before it.

### Independent control flow

Separate independent control-flow blocks with a blank line:

```go
if request == nil {
	return ErrInvalidRequest
}

if err := ctx.Err(); err != nil {
	return err
}
```

After a completed control-flow block, add a blank line before a separate
statement or logical unit.

### Return and break

`return` and `break` begin a separate logical group when another statement
precedes them in the same block:

```go
snapshot := execution.snapshot()

return snapshot
```

Do not add an artificial leading blank line at the start of a function or block.

## Comments

Do not mechanically comment every symbol. Comments should explain contracts,
ownership, invariants, or non-obvious decisions, including:

* protobuf compatibility choices;
* logical resource ownership and release semantics;
* cancellation and shutdown behavior;
* lock ordering and concurrency assumptions;
* bounded stream behavior;
* security assumptions and sanitization.

Exported public server and client APIs should have useful contract-focused doc
comments. Avoid comments that merely restate a symbol name or signature.

## Engineering discipline

For every non-trivial change:

1. identify the owning Wire subsystem;
2. identify protocol, API, lifecycle, and security invariants;
3. choose the smallest coherent implementation;
4. add or update contract-focused tests at the owning layer;
5. evaluate concurrency, cancellation, and cleanup;
6. evaluate untrusted-input and resource-exhaustion implications;
7. evaluate protobuf and public API compatibility;
8. run narrow validation first;
9. broaden validation according to risk;
10. update affected documentation;
11. perform [the review checklist](../REVIEW.md);
12. fix findings and rerun affected validation;
13. report actual validation and limitations accurately.

Do not perform opportunistic refactors unrelated to the task. A task is not
complete merely because the first implementation compiles or tests pass.

## Tests and validation

Test behavior at the layer that owns it and add integration coverage when a
contract crosses layers:

| Behavior | Owning test layer |
| --- | --- |
| Protobuf/API compatibility | Buf lint and breaking checks |
| Server request semantics | `server/internal/grpcserver` tests |
| Logical ownership and limits | `server/internal/core` lifecycle tests |
| Public Universal API round trips | `test/integration` using the public client/server and hosted API spies |
| Native Ferret ecosystem compatibility | `test/ferret` nested module using the native engine, Ferret UAPI adapter, and public Wire APIs over real gRPC |
| Low-level facade and protocol integration | `server` integration tests |
| Cancellation and cleanup | Lifecycle and integration tests |
| Debugger commands and inspection | Core and integration debugger tests |
| Client facade and conversions | `client` contract tests |

Lifecycle-sensitive changes should cover positive behavior and relevant
cancellation, disconnect, shutdown, stale or unknown IDs, double cleanup,
concurrent operations, slow consumers, and panic paths. Use bounded test waits
and deadlines. Check cleanup errors.

Run the race detector for concurrency-sensitive changes. Never claim validation
passed unless the command actually ran successfully.

Canonical repository validation is:

```sh
make fmt
make check-fmt
make lint
make generate
make check-generate
make proto-lint
make proto-breaking BUF_BREAKING_AGAINST=.git#branch=main
make check-tidy
make check-ferret-tidy
make vet
make test
make test-ferret
make test-race
make test-ferret-race
make build
```

Use the relevant subset for narrow iteration, then broaden according to risk.
`make generate` is required when generator inputs change.

The native suite complements the exhaustive spy contracts; neither replaces the
other. Root `./...` commands exclude the nested module. Its explicit test/tidy
targets use `GOWORK=off`; formatting, lint, and vet cover both modules. Keep
released native Ferret dependencies inside that module. See the
[native suite guide](../test/ferret/README.md) for pins, ownership, and coverage.

### Lint and formatting

`make fmt`, `make check-fmt`, and `make lint` install the pinned,
checksum-verified golangci-lint release under `bin/tools/golangci-lint/`
when needed. First use needs download access, `curl`, and a POSIX shell
such as Git Bash on Windows. `make install-lint` installs it explicitly.
Tool selection follows the host platform, including during cross-compilation.

The [lint configuration](../.golangci.yml) lists the active checks and formatters.
Formatting uses `gofmt` and `goimports` and groups `github.com/MontFerret` imports.
Formatting, format checks, lint, and vet cover handwritten code and tests in both
modules. Generated and vendor code are excluded from lint and formatting.

Fix findings at their source. An intentional contract may need a narrow
suppression such as `//nolint:errorlint // Verify the original error is returned unchanged.`
Name the linter, explain the reason, and keep intentional exact-error and
panic-identity assertions. The existing capitalization exception applies to
Staticcheck warnings for error literals that begin with the proper name
“Wire.”

## Performance

A change is performance-significant when it can materially affect RPC latency,
event throughput, allocations per request or event, serialization, buffering,
synchronization, execution hot paths, resource lookup, cancellation, or
concurrent clients.

For meaningful hot-path changes, run or add a representative benchmark and
compare `ns/op`, `B/op`, and `allocs/op`. Investigate material regressions. Do
not micro-optimize speculative paths at the expense of clarity, security, or
correctness. If the environment cannot run a required benchmark, report that
fact rather than claiming benchmark validation.

## CI and documentation synchronization

CI uses the Makefile's canonical targets on Linux, macOS, and Windows. Linux
also runs Go lint, race detection, protobuf linting, generation consistency checks,
and pull-request Buf breaking checks against the fetched base branch. Keep CI
orchestration in the workflow and command composition in the Makefile.

Documentation is part of implementation. Keep detailed architecture, protocol
design, lifecycle semantics, security considerations, and other design
documentation under `docs/`. Keep `AGENTS.md` concise and use it to reference
the relevant documents rather than duplicating their contents.

Update the appropriate documentation whenever a change affects documented
architecture, protocol behavior, lifecycle semantics, public APIs, security
assumptions, supported transports, or development workflow. Update `README.md`
when the change affects its user-facing overview, setup, or examples, and keep
protobuf comments synchronized with the protocol contract they describe.

Avoid documentation churn for behavior-neutral internal changes. If a public
change requires documentation in another Ferret ecosystem repository that is
not in scope or available, identify the exact follow-up in the final report.

## Scope discipline

Wire is a narrow bridge between Ferret and external tooling. Do not allow it to
become another Ferret runtime, an LSP or DAP implementation, a module registry,
a plugin manager, an application framework, or a distributed execution system.
New responsibilities require a concrete architectural reason and an explicit
contract.

## Final reporting

For non-trivial changes, report concisely:

* owning subsystems and files changed;
* protocol and public API behavior changed or preserved;
* lifecycle, concurrency, and security impact;
* tests added or updated;
* exact validation actually run;
* benchmark results when applicable;
* documentation impact;
* completion of mandatory self-review and corrected findings;
* remaining limitations or skipped validation.
