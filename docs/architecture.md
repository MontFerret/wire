# Wire Architecture

Wire is a security-sensitive RPC boundary that exposes a host application's
configured Unified API runtime to external tooling. It adapts the API's
execution and debugger contracts across a process boundary without assuming a
particular runtime implementation.

## Boundaries and ownership

The package dependency direction is:

```text
consumer → client ────────────────┐
             ↕ protobuf/gRPC      ├→ pkg/execution, pkg/debugger, pkg/failure
host → server → server/internal ──┘→ Unified API → runtime implementation
```

| Concern | Owner |
| --- | --- |
| FQL, runtime, output encoding, and debugger semantics | Unified API and runtime implementation |
| Runtime construction, configuration, policies, and application state | Host application |
| Versioned RPC contract | Protobuf definitions |
| Shared execution, debugger, and failure semantics | `pkg/execution`, `pkg/debugger`, and `pkg/failure` |
| RPC adaptation | `server/internal/grpcserver` |
| Logical connections and resources | `server/internal/core` |
| Public server lifecycle | `server` package |
| Go client facade | `client` |
| Listener and host security policy | Host and Wire server layer |
| Client channel construction and lifetime | Client `New`, or the caller with `From` |
| DAP translation, LSP, and language intelligence | ferretd and compiler tooling |

Runtime implementations must never depend on Wire. Wire must not absorb DAP,
LSP, or host security/configuration policy for downstream convenience. The server
integrates host-supplied gRPC credentials and middleware;
certificate identities, trust roots, authentication, and authorization policy
remain host responsibilities.

`client.New(ctx, target, options...)` and `client.From(ctx, conn)` return the canonical `api.Runtime` interface.
Private adapters implement `api.Plan`, `api.Session`, and `api/debugger.Session`;
normal output is the one-shot `api.Output` interface defined by `api/result`; debugger events carry detached `*api.Content`. The client
does not re-export aliases or expose a second resource or event model.
Its logical connection, allocation handles, RPC clients, and watches remain
private within the owning client package.

`New` creates an independent gRPC channel with verified TLS and system trust by
default. Plaintext requires `WithInsecure`; custom transport and per-RPC credentials
pass through gRPC. `From` borrows the caller's configured transport on every path.
Both complete the Wire handshake eagerly and return `api.Runtime`; this constructor
API change does not change the protocol. Startup cancellation is linked before
stream creation and detached at publication while context values and outgoing
metadata remain available. Rollback is bounded and detached and may outlast startup
cancellation. Runtime and resource `Close` methods release logical resources through
existing reference accounting; final connection teardown also closes a `New`-owned
channel after attempting logical cleanup and canceling the Connect stream. Only
`From` leaves physical transport caller-owned.
`server.New` accepts `api.Runtime` directly. Optional host identity is
`server.RuntimeIdentity`, supplied through `WithRuntimeIdentity`.

## gRPC service composition

`grpcserver.Server` constructs and registers five dedicated implementations.
It contains only those service instances and owns no RPC handlers. Each service
embeds its corresponding generated service base and adapts one protocol domain.

| Service | Invocation and ownership |
| --- | --- |
| RuntimeService | Opens/closes logical connections; calls `core.Run` with the borrowed runtime and connection store |
| PlanService | Calls `core.CompilePlan` with the borrowed runtime and connection store; releases plans through that store |
| SessionService | Resolves a Plan in the connection store and calls its `NewSession` |
| ExecutionService | Resolves a Plan or Session for execution creation; resolves Execution for exclusive output delivery, watches, cancellation, and release |
| DebugService | Resolves a Plan for debugger creation; resolves DebugSession for commands, inspection, watches, and release |

`prepareOperation` resolves the connection and returns its resource store plus
an ordinary `context.Context`. The context preserves request values and deadlines
and joins connection cancellation; each handler cancels it to detach the lifetime
callback. There is no dependency-carrying operation context.
Normal output delivery resolves the same connection-scoped store directly and
lets `Execution.ReadOutput` join the request to the execution lifetime, which
already inherits connection and durable-session cancellation.

Services convert protobuf sources and options to canonical API types before
calling core. Source/diagnostic, option/value, output, execution, debugger, and
failure conversions are grouped at the transport boundary. Protocol and optional
host identity come from transport configuration; runtime version comes exclusively
from the borrowed `api.Runtime.Version(ctx)`. These values do not belong to resource
management. Domain errors supply shared Wire categories; gRPC owns status mapping and uses the same
category serialization as terminal failures. Canonical diagnostic extraction
is shared within server error handling.

## Execution and host boundaries

Normal results cross Wire through `api.Output`: immutable `Metadata`, synchronous
`Consume`, materializing `Collect`, and idempotent `Close`. An Execution invokes
hosted Run exactly once, establishes metadata, and owns the returned output until
consumption or abandonment settles. External Metadata, Consume, and Close calls
use the existing panic boundary. An output-operation panic poisons a durable
session; a Wire-owned consumer panic remains a Wire defect. Temporary sessions
close after their output; caller-owned sessions remain reusable after settlement.

The client allocates an execution and opens `ReadExecutionOutput`, awaiting its
header before returning a handle. Preparation failures return no handle. Later
execution, encoding, delivery, and cleanup failures are consumed with the output.
The handle retains the runtime reference. Consumption and invocation contexts
jointly bound delivery; Close waits for an active callback before finalizing.
Cleanup errors remain available through repeated Close calls. Invalid/canceled
admission never claims or disrupts a handle. Metadata is local and immutable.

`internal/outputstream` owns output-specific framing, splitting, validation and
actual-byte accumulation. The transport sends a header, bounded ordered chunks,
and an explicit terminal with byte accounting and sanitized failure/context flags.
The size calculation includes each RPC envelope. Framed execution, command, and
debugger-watch responses use identity compression, selected inside recovery and
before host middleware can send headers. This makes protobuf size an exact
transport payload budget even when a request uses gzip. Host middleware must
preserve that selection. No aggregate cap or allocation from advertised total
length is used. Normal delivery caches its chunk budget per execution service. Its handler coordinates ReadOutput and terminal framing, with
one dedicated sender and the existing execution goroutine producing chunks across
an unbuffered handoff. At most one detached message is being sent and one is held
by the producer. Success waits for the terminal Send to finish; send failures
remain transport errors even when they also cancel hosted consumption. Detached
senders recover host SendMsg panics using the same sanitized transport status as
the handler interceptor; they do not cross the hosted UAPI panic boundary.
Wire-generated framing-limit errors retain ResourceExhausted across execution
callbacks without allowing arbitrary hosted statuses through sanitization.

Each outgoing chunk has a fresh shared allocation for its protobuf frame and
chunk wrapper. The writer detaches borrowed payload bytes before handoff; the
frame, wrapper, and payload remain stable even after Send returns, because
transport observers may retain them. RPC envelopes remain transport-owned.

ReadOutput joins request and execution cancellation once for hosted consumption.
Cancellation returns the handler independently of a stalled Send or hosted
cleanup, unblocking transport delivery while the execution owner settles cleanup.
Callbacks may outlive the canceled handler, so the handoff channel is never closed
and the handler does not inspect writer state on that path. Release retains quota
accounting until cleanup settles. Hosted code must still honor cancellation;
Wire cannot forcibly stop it. On the client, the output's existing lifetime callback
cancels active consumption; its consumption context preserves caller values and
the earlier of the invocation and consumption deadlines without duplicate links.
Cancellation marks active output as stopping before requesting interruption.
Admission also observes active-context cancellation directly so asynchronous
cancellation callbacks cannot admit a competing consumer as ordinary active use.
Execution event history contains metadata and failures, never bulk bytes.

Debugger output remains fully materialized `*api.Content`. After dequeueing each
semantic event, RunCommand and WatchDebug send the same output frames. Frames have
no event sequence and never enter event queues. One framed transfer serves both
snapshot and command-result projections. Each observer delivers independently; a stalled
observer cannot block commands or other observers. Terminal content stays owned by
the server for replay until release. A separate delivery lifetime survives normal
debugger completion and ends on resource release or connection shutdown. Failed
publication uses full resource release to detach both debugger lifetimes before
returning its pending reservation. Snapshot and command-result projections retain
separate detached payload copies, as do independently mutable watcher snapshots. Sharing immutable internal storage
would require a distinct ownership change; completion does not copy state.output
again after its initial capture. The client publishes an event only after complete
reconstruction, joins observed semantic errors with transfer errors, and returns detached content that survives session closure.

Wire preserves content presence separately from size: no chunks means absent;
an empty chunk means present empty. Fully transferred partial content retains its
original metadata alongside hosted errors. Known-length mismatch is an error on
otherwise successful transfer. Chunked RPC delivery does not imply incremental
query evaluation. Wire never decodes payloads into runtime values.

The host supplies the configured runtime and explicitly selects its endpoint:

```go
wireServer, err := server.New(hostRuntime)
if err != nil {
    return err
}
return wireServer.Run(ctx, "127.0.0.1:50051")
```

Construction never listens, binds, dials, or inspects the environment. `Run`
creates a TCP listener only at its supplied address, while `Serve` accepts
caller-created listeners for custom transports. gRPC closes accepted listeners
when serving returns. Both paths borrow the runtime and share constructor
security configuration. Wire never reconstructs host modules, functions,
policies, resources, or runtime configuration.

Constructor and managed-startup options retain named function types over private
configuration. Builders from `go-options` validate values before applying their
setters. The server invokes every non-nil option once in registration order and
joins all failures, including nil-option errors, before construction or startup
reservation. Failed configuration is discarded; a valid later override does not
erase earlier errors. `MapValues` reports every invalid limit under a relative
field-key label, with unspecified field-error order. `SliceEach` identifies nil
interceptors by relative index in ascending order. Collection wrappers omit
aggregate values while preserving child causes and rejected values. Existing
defaults and accepted values are preserved.

### Public serving lifecycle

Server admission has one mutex-protected state: idle, starting, serving, or
terminal shutdown. Reservation precedes managed listening; no network operation,
hosted call, listener close, or cleanup wait holds that mutex. Bind/pre-serving
cancellation failure releases a reservation only while shutdown has not committed.
Successful serving commitment is single-use. Competing starts cannot close the
accepted invocation's listener or initiate its shutdown. Startup racing shutdown
cancels listening, closes any late managed listener, and never restores idle state.

`Run` manages shutdown on serving-context cancellation, explicit `Shutdown`, or
serving failure. Its default budget is 30 seconds, overridable with a positive
`WithShutdownTimeout`. The budget starts at shared shutdown commitment, including
when an explicit background shutdown wins first. Shared deadline updates only
shorten the effective deadline. Serving-context deadlines trigger shutdown but
are not reused as managed cleanup deadlines. `Serve` retains caller-coordinated
cleanup and receives no default budget.

Registry shutdown seals connection admission and commits cancellation of every
retained scope before waiting. Captured connection owners retain cleanup results
even if membership is removed concurrently. Descendant cleanup remains detached,
exactly once, and independent of waiter cancellation. Logical scopes are cancelled
before graceful transport shutdown so long-lived Connect streams cannot prevent
teardown from starting.

At deadline expiry transport is forced to stop independently of hosted cleanup
and the managed wait ends. Transport stopping and resource settlement are
separate facts: an uncooperative hosted Close still belongs to the committed
cleanup owner. Later Shutdown calls observe eventual settlement and its retained
result. A successful Run return means serving and managed cleanup settled;
timeout matches context.DeadlineExceeded and makes no settlement guarantee.
Genuine serving errors survive cancellation races, and independent known serving
and cleanup failures remain joined. Neither path closes the borrowed runtime.

The Connect handshake requires Wire revision `v2` and output framing version 1 and contains the logical connection ID, Wire protocol identity,
the exact portable runtime version, and optional host-supplied identity. Runtime
version is independent of `RuntimeIdentity.version`: the latter describes the
host application or instance. Version retrieval uses the stream context joined
with logical connection cancellation, inside the external implementation panic
boundary. Failure reclaims the connection and follows existing sanitized error
and context-status conventions. Presence distinguishes an empty successful
version from an unsupported older handshake. Wire does not expose Ferret-specific
build/Git metadata, runtime capabilities, or module inventories. The API's portable
`diagnostics.Diagnostics` collection is preserved, but it has no severity or
general structured runtime-error taxonomy. Wire keeps only categories needed
to operate the remote lifecycle and sanitizes implementation failures.

### External implementation panic boundary

Calls into the host-supplied implementations of `api.Runtime`, `api.Plan`,
`api.Session`, and `debugger.Session` cross an explicit panic boundary. The
boundary converts an implementation panic into a typed internal error that
retains the panic value and stack for diagnostics. Ordinary returned errors pass
through unchanged, and neither panic values nor stacks cross the sanitized
protocol boundary.

Session-option preparation occurs before entering the panic boundary, which
covers only the external method invocation. Wire validation,
registries, state transitions, snapshot construction, event publication,
bookkeeping, and lifecycle orchestration remain outside it. A panic in
Wire-owned code is a programming defect and follows the existing server or
detached-cleanup panic policy rather than being mislabeled as an implementation
failure.

Containment does not make a stateful implementation safe to reuse. A panic from
a temporary execution session fails that execution and the session is closed
exactly once. A panic from a durable normal Session fails the active Execution
and poisons the Session against subsequent runs until release closes it. Any
debugger operation panic before teardown fails the logical debug
session, publishes its terminal failure, rejects subsequent runtime commands,
and starts idempotent debugger cleanup. A constructor panic fails only the
attempted resource; it does not disable the borrowed runtime or invalidate its
parent plan. Cleanup panics are retained as cleanup errors, while teardown
continues across unrelated resources.

## Protocol contract

The versioned protobuf API, currently `ferret.wire.v1`, is canonical. Generated
Go bindings are derived artifacts. The current schema is an intentional
pre-stable v1 contract reset around the Unified API, not a v2 fork. Removed
field numbers, names, and enum values remain reserved. After this reset is
released, incompatible changes require deliberate versioning and Buf review.

Protocol messages remain independent of private Go implementation structures
and do not mirror DAP or LSP for downstream convenience. An incompatible
redesign requires a new protocol version and a Buf breaking check against the
intended base branch.

Connection, plan, normal-session, execution, and debug-session IDs are opaque and
server-issued. They are scoped to one logical connection and cannot be inferred
or transferred to another connection. The handwritten Go client keeps these
IDs private; see [Client Handles](client.md).

Execution and debugger snapshots use the canonical types in `pkg/execution` and
`pkg/debugger`; terminal failures use `pkg/failure`. Those shared packages
contain no connection, plan, normal-session, execution, or debug-session identity and do not
depend on client or server implementation packages. Debugger values use the
canonical `api/debugger` and `api/source` types. Protobuf messages remain
transport representations and are converted explicitly at the gRPC server and
client boundaries. Both directions validate coordinates, IDs, references, and
enum values before conversion; invalid runtime values become sanitized
internal failures, while malformed server responses become local client
errors.

Only errors typed as `diagnostics.Diagnostics` are converted. Wire does not
parse error strings or expose arbitrary causes. Immediate diagnostics are a
separate gRPC status detail; asynchronous diagnostics are stored on the
failure snapshot. Source content, semantic source names, ordered annotations,
ranges, kinds, hints, and notes remain intact.

Compilation uses `api.Source` throughout the client and core. The protocol has
cohesive `Source`, `Position`, `Span`, `Location`, and `Range` messages. Wire
validates coordinates and preserves span values without assigning units to
them. `Location.SourceName` and protocol `source_name` do not imply a local
filesystem path. Debugger transport preserves event depth, requested and resolved
breakpoint locations, binding and bound state, point and function IDs, frame
function IDs, variable flags, value references, stop reasons, and hit
breakpoint IDs. Frame order is the zero-based index accepted by frame-local and
evaluation calls; no redundant frame index is transmitted.

Parameters preserve exact signed `int64` separately from finite protobuf
doubles. Both adapters reject NaN and infinities, including when nested.
Positive debugger value references are valid only in the current stopped state;
zero is never a request reference, and resume makes prior references stale.
The retained debug session serializes one normalized Variables read with commands,
checks its length before copying, and detaches count pointers before unlocking.
Core commits its page and handles together. Wire then validates and measures the
protobuf response and sends it with identity compression. On the client, both
the request context and the debug session lifetime bound delivery. A failed
delivery leaves already published handles available while the stop lasts.
Wire owns neither a child cache nor a reference table.

The complete RPC and message contract, classification audit, and known Unified
API gaps are documented in [Wire Protocol](protocol.md).

## Logical lifecycle and concurrency

A Wire connection is the logical ownership scope established by the long-lived
`RuntimeService.Connect` stream, not a physical HTTP/2 or socket connection:

```text
Wire connection
├── direct runtime executions
└── plans
    ├── direct executions
    ├── normal sessions
    │   └── one active execution
    └── debug sessions
```

`ConnectionRegistry` is the only server-wide resource index. It owns connection
capacity, active/closing membership, and shutdown admission. `Connection` owns
its ID, cancellation context, retained close result, and one `ResourceStore`.

The store contains typed maps for plans, normal sessions, executions, and debug
sessions. IDs resolve only in the requesting connection's store; there are no
global resource maps or owner-ID indexes. Plans hold their child collections,
normal sessions hold their active execution, and children retain direct parent
references. Resources remain in the store while closing and are removed only
when cleanup settles.

`CompilePlan` and `Run` take the borrowed `api.Runtime` and store explicitly.
They own root allocation; neither introduces another runtime wrapper. A Plan
owns its hosted `api.Plan`, parameter metadata, child creation, and descendant
cleanup. A normal Session owns its hosted `api.Session`, poisoning state, and
execution admission. Execution owns asynchronous work, snapshots, cancellation,
and watches. DebugSession directly owns its hosted `debugger.Session`, command
state, breakpoint bookkeeping, watches, and close. No operation managers,
debugger controller, or cross-resource lifecycle manager intervene.

The client adapter uses the same ownership tree to reclaim allocations whose
responses are lost. Unknown Session IDs invalidate their Plan; unknown
Session-owned Execution IDs invalidate their Session; unknown root allocations
invalidate the logical Runtime. For an unknown child, a failed narrow release
advances to the next known ancestor before logical connection cleanup:
Session → Plan → Runtime. Connection cleanup includes Connect-stream
cancellation when release cannot be acknowledged. Known-ID release failures
retain and return the cleanup error without automatic ancestor invalidation.
An undelivered release can leave the hosted child until explicit ancestor
cleanup; a lost acknowledgement after committed cleanup permits Session reuse.
Acquisition and automatic release waits each have a 30-second bound. Successful
narrow cleanup preserves siblings outside its subtree. Whole-connection recovery
also releases an owned channel but never closes a borrowed physical transport. See [Client Handles](client.md)
for the cancellation contract.

`Execution` and `DebugSession` share a private event stream that owns sequence
allocation, latest-event replay, bounded buffers, subscription accounting, lag
eviction, and channel shutdown. It has no execution/debugger semantics.
DebugSession also retains a cohesive state value and breakpoint set; the set
owns the Wire limit and successful breakpoint records.

Creation reserves capacity before invoking the hosted API. Pending, published,
and closing resources all count toward the connection's limit. Publication
checks request cancellation, connection admission, and live ancestors under
the store mutex. Failure or abandonment closes returned hosted resources before
releasing the pending reservation. Constructors return real resource handles;
shared snapshots carry no ownership identity.

The store mutex protects maps, reservations, parent links, and allocation/release
admission. Creation gates are incremented under that mutex before release can
start waiting. Connection cancellation shares this admission lock. Resource
state locks must never be held while acquiring the store mutex. Hosted calls,
recursive release, and cleanup waits run without it.

Release belongs to each resource. Plan release gates new descendants and waits
for admitted constructors, releases executions, normal sessions, and debug
sessions, then closes its hosted plan. Session release cancels its lifetime,
waits for execution publication, releases its execution, then closes its hosted
session. The execution slot remains occupied until release finishes, even after
a terminal result. Execution/debugger release detaches storage only after local
cleanup settles. All removals also update direct parent links.

Ordinary API closure is separate from transport release. `Plan.Close` commits
constructor admission under the store mutex, waits outside it for admitted
constructors (including asynchronous temporary-session creation), and closes
only the hosted plan. Publication admitted before that close remains legal.
Existing sessions continue to reserve executions without reopening plan
constructor admission. Closing plans remain charged to quotas until transport
release. The client retains the plan transport handle until its last child
closes, then releases it.

The public runtime uses admission and reference accounting: each admitted root
call retains the connection; a successful compile transfers that reference to
its plan. Runtime Close gates new root calls and releases immediately only if
there are no references. The last operation or resource performs deferred
connection teardown and receives any resulting error. Earlier close results
remain stable. Optional channel ownership is attached to that connection teardown,
not to Runtime.Close itself. Logical cleanup is attempted before stream cancellation
and owned channel closure, including failure and timeout paths. Definitive Connect
termination commits the same teardown after publishing stream-reader completion;
the optional client ConnectionLifetime exposes that reader completion and its
retained unexpected-loss cause. Transient RPC failures retain their existing classification. No lifecycle lock spans
RPCs, channel closure, or cleanup waits. Recovery explicitly uses cascading transport
release, never ordinary API Close. All server admission and parent links remain under the
store mutex; hosted calls and cleanup waits remain outside it.

Connection teardown cancels in-flight work, closes store admission, waits for
pending creation, and settles executions, sessions, debuggers, and plans. Server
shutdown rejects new connections and closes the existing connections. Neither
path closes the borrowed runtime.

DebugSession has separate operation and state mutexes. Its operation mutex
serializes stopped-state commands, inspection, breakpoint bookkeeping, pause,
and command completion. The breakpoint set uses that mutex without adding a
redundant lock. The state mutex protects snapshots and transitions and never
spans a hosted API call.

Release is committed teardown. Concurrent callers observing the same in-flight
release wait for its retained result. After teardown finishes, the resource ID
is stale and returns the relevant structured not-found error; permanent
tombstones are not retained. Logical ownership is not coupled to grpc-go
transport internals, peer addresses, or socket identity. Leases, TTLs,
heartbeats, and reconnect tokens require a separate explicit contract.

Every stateful resource has explicit synchronization, cancellation, ownership,
and termination. Context cancellation propagates into Unified API operations.
Debug inspection cannot wait through a resume and then inspect a later stop.
An asynchronous resume releases the operation mutex while the runtime command
is active so `Pause` and close can reach the hosted debugger. Command completion
reacquires the operation mutex before committing state, which keeps pause
responses and event ordering deterministic. Close cancels the session and calls
the hosted debugger without waiting behind a potentially blocking stopped-state
operation, then serializes the final state and event commit.

The additional `RunCommand` RPC returns a canonical event independently from a
sanitized command error. Its Start stream remains open after the initial stop,
retaining the Start context; resume streams finish with their individual result.
The public client uses this path without fallback. Command contexts combine
request and debugger lifetime cancellation. Canceling a request does not release
the handle; explicit Close cancels execution and settles admitted commands.
Live command streams are bounded per debugger to the configured watcher limit
plus one slot for the retained Start lifetime. Slots remain charged until their
RPC handler exits. Legacy asynchronous commands and non-owning watches remain available. Snapshots
also carry the command envelope so event errors and command errors stay distinct.

Breakpoint publication and terminal commitment serialize through the operation
mutex. Replacement calls the hosted atomic method once and counts the resulting
set, subtracting removed entries in the selected source. No rollback follows
publication or a lost reply. Enumeration reads the hosted implementation while
open. Explicit client Close settles hosted closure, captures a final snapshot or
enumeration error, then releases; subsequent enumeration uses detached retained
data. Default-frame inspection/evaluation and default/explicit binding operations
remain distinct hosted calls. Every context-taking operation validates context
before and after admission.

Event buffers are bounded and producers are non-blocking. Each watch first
replays the latest published snapshot, then receives ordered
changes through one terminal snapshot. Cancelling or disconnecting a watch
detaches only that watcher; execution and debugging continue under their
resource lifecycle. Slow clients cannot block runtime work or create unbounded
queues and are detached with resource exhaustion. Watcher slots remain owned
until the stream handler exits, including after lag or a terminal snapshot.
Detached cleanup has a named owner, is panic-safe, and terminates
deterministically.

Each resource release follows the existing detached-release terminal policy:
its recovery settles release waiters and store bookkeeping if Wire
orchestration panics. This is distinct from `panicboundary`, which guards only
external implementation calls. Normal-session release invokes the hosted
`api.Session.Close` through that boundary and retains the cleanup result.

Direct Plan execution, normal Session run, and direct Runtime run construction
publish running state. Debug-session construction
publishes created state before the resource is returned, so every fresh debug
watch has a snapshot without adding a Get RPC. Start, continue, and the three
canonical step operations publish running before invoking the debugger; their
completion then publishes stopped or terminal state with a monotonic sequence.

## Limits and security

Every Wire server is a potential remote-code-execution boundary, including over
local IPC. Requests and lifecycle identifiers are untrusted.

`DefaultLimits` supplies the secure baseline:

| Resource | Default limit |
| --- | ---: |
| Logical connections | 64 |
| Plans per connection | 128 |
| Normal sessions per connection | 128 |
| Executions per connection | 128 |
| Debug sessions per connection | 32 |
| Watch streams per execution or debug session | 8 |
| Breakpoints per debug session | 256 |
| Inbound gRPC message | 4 MiB |
| Outbound gRPC message | 4 MiB |

Hosts may replace the complete positive set with `WithLimits`. Pending,
active, and closing resources all count. Implementations validate identifiers,
required fields, ranges, and state; bound client-controlled allocations; and
sanitize internal failures and panic values. They do not leak unnecessary host
details, trust client-provided ownership, bypass host runtime policies, or
introduce limit bypasses.

Portable diagnostics may contain the source text and semantic name supplied to
the runtime. Hosts should treat those fields like the original request. Runtime
error strings, panic values, stacks, and implementation-specific diagnostic
objects remain behind the sanitization boundary.

`WithTransportCredentials` passes validated non-nil host credentials to gRPC;
without them, Wire provides no encryption or authentication. Host unary and
stream middleware applies globally with recovery outermost, then the compression
policy for variable pages and framed output, host registration order, and Wire
handlers. Empty lists are no-ops, nil entries fail construction, and captured
lists are copied. Middleware contexts, metadata, and authenticated
peer information retain gRPC semantics. Message/resource limits cannot be replaced
through these options.

Authentication is not tenant isolation: logical connection/resource IDs are not
bound to a principal introduced by middleware. Stream establishment authentication
does not automatically enforce later token expiry or revocation. Listener exposure,
certificate/trust policy, authentication, authorization, and host runtime policy
remain host concerns. Wire supplies no default endpoint or plaintext fallback.
See [Security configuration](security.md) for host/client examples.

## Scope

Wire remains a narrow bridge. It is not another Ferret runtime, a DAP or LSP
implementation, a module registry, a plugin manager, an application framework,
or a distributed execution system. New responsibilities require a concrete
architectural reason and an explicit contract.

## Universal API contract

Wire targets `v1.0.0-alpha.22`; the retained methods and owning tests are listed in
[Universal API integration coverage](../test/integration/README.md#interface-coverage).
Run must return a non-nil output handle on successful preparation; `(nil, nil)`
is invalid. Content may be absent, empty, complete, or partial with a terminal error.
Compile calls `api.Plan.Params(ctx)` with its allocation context and copies the
fallible parameter metadata before publication; metadata error or panic closes the unpublished plan once and joins cleanup errors.
Anonymous sources and explicitly empty filesystem roots/content types pass through
unchanged. Wire owns structural protocol checks; hosted implementations own source
validity, filesystem interpretation, and codec validation.

Preparation failures before an output metadata header use an RPC status. Canonical
query diagnostics normally carry the execution-failure category. If closing an
output during preparation also panics, both the RPC and execution snapshot report
an internal-runtime failure and retain the canonical diagnostics. Existing domain
classifications, context statuses, and Wire delivery-limit provenance keep their
precedence. Private host errors and panic values remain behind the boundary.
