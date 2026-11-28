# Wire protocol

`ferret.wire.v1` is the pre-stable remote projection of the Unified API. The
protobuf sources under `proto/ferret/wire/v1` are normative; this document
records why every retained symbol belongs at this boundary and why removed
symbols do not.

## Service declaration and compatibility

Peers use handshake revision `v2` with the `ferret.wire.v1` protobuf namespace.

`RuntimeService` is declared in `runtime_service.proto`. Its shared connection,
output, and failure messages remain in `runtime.proto`; this separation lets
`Run` reference the existing Execution message without an import cycle.
The service's full name is unchanged. Existing Connect and CloseConnection
paths, message names, field numbers, and streaming contracts are preserved.
Generate clients from the updated inputs to obtain `RuntimeService.Run`,
with `RunRequest` and `RunResponse`.

Buf retains its FILE policy, with only SERVICE_NO_DELETE ignored for the old
`runtime.proto` declaration location. PACKAGE_SERVICE_NO_DELETE and the normal
RPC deletion, signature, and streaming checks remain active, so this file move
does not permit deleting or changing the service contract.

## Classification taxonomy

| Class | Meaning |
| --- | --- |
| A | Unified semantic: a portable concept owned by `github.com/MontFerret/api`. |
| B | Wire resource concern: logical identity, ownership, lifecycle, limits, or replay needed only because the API is remote. |
| C | Transport concern: protobuf/gRPC framing, status details, encoded parameter representation, or sequencing. |
| D | Implementation leakage: a Ferret-native or host-specific concept that must not appear in Wire. |
| E | Historical artifact: a redundant or superseded v1 shape retained only as a reservation or breaking-change record. |

Only A-C concepts exist in the final schema. D and E concepts are listed under
[Removed surface](#removed-surface).

## Ownership and lifecycle

One `Connect` stream creates a logical connection independently of the physical
HTTP/2 connection. The server sends one handshake and keeps the stream open as
the connection lifetime signal. Several logical connections may share one
transport, but their IDs and resources cannot be mixed.

```text
Connection
├── direct Runtime Execution
└── reusable Plan
    ├── direct Execution
    ├── durable Session
    │   └── one active Execution
    └── DebugSession
        └── debugger.Session
```

IDs are opaque, server-issued, and scoped to the owning connection. Releasing a
resource makes its ID stale. Releasing a normal Session rejects new runs,
settles its active Execution, and closes its hosted `api.Session`. Releasing a
Plan settles direct executions, normal sessions, and debug sessions before
closing the Plan. Closing a connection or losing its Connect
stream first prevents new children, waits for in-flight creation, then settles
executions, normal sessions, debug sessions, and plans. Wire borrows the
configured `api.Runtime` and never closes it. `Run` explicitly
creates and manages a TCP listener; `Serve` accepts a caller-created listener
that gRPC closes when serving returns. Both use constructor-configured security.
See [public serving lifecycle](architecture.md#public-serving-lifecycle) and
[security configuration](security.md).

`Compile` and `CompileDebug` create reusable Plans. Each `Execute` creates a new
temporary `api.Session`. `CreateSession` instead constructs one durable
`api.Session`; each sequential `RunSession` creates a distinct Execution that
invokes the same hosted session. `RuntimeService.Run` creates a connection-owned
Execution that calls the borrowed `api.Runtime.Run` directly. Each
`CreateDebugSession` creates a new `debugger.Session` from a debug Plan.
Cancellation or `Terminate` changes runtime state but does not release the
remote resource. The corresponding Release RPCs are the ownership operations.

## State, watches, and debugger references

Execution creation publishes a running snapshot. Debug-session creation
publishes a created snapshot. A fresh watch always replays the latest created,
running, stopped, or terminal snapshot, then observes ordered changes. Sequence
numbers are positive and monotonic within one resource history. A debug event
also carries a kind because start and continue both produce running snapshots.

Execution snapshots carry metadata and lifecycle failures without payload bytes.
Debugger terminal snapshots retain content descriptors and replayable materialized
content. Cancellation can coexist with failure information. A stopped debug snapshot carries its stop reason, range, depth, and
breakpoint hits when applicable; a runtime-error stop may also carry a failure.

Watches are non-owning. Cancelling or disconnecting one watch releases only
that subscription and never cancels the execution or debugger. Producers do
not block on consumers. Watcher counts and buffers are finite; a slow watcher
is detached with `ResourceExhausted`. Terminal state remains replayable until
explicit release, so no redundant Get RPC is needed.

A positive value reference is scoped to one session and one stop. Zero indicates a
scalar or summary-only value. Starting or resuming execution expires previous
references. During a stop, unresolved references match
`debugger.ErrInvalidValueReference`. See [variable inspection](#variable-inspection).

## Variable inspection

Revision `v2` requires `ConnectRequest.protocol_version = "v2"` and
`ConnectResponse.protocol = {name: "ferret.wire", version: "v2"}`.
Output framing separately requires version 1. The protobuf namespace remains
`ferret.wire.v1`. A revision mismatch is terminal for startup.

| Client | Server | Connect result |
| --- | --- | --- |
| v2 | v2 | Opens a logical connection with paginated inspection |
| alpha.5 | alpha.5 | Opens a legacy connection with unpaged inspection |
| alpha.5 | v2 | Missing request revision fails before admission and hosted Version |
| v2 | alpha.5 | Client rejects the response before runtime publication and reclaims the legacy connection |

The existing Variables RPC carries one positive reference and a UAPI page.
The empty filter selects named children followed by indexed children. `named`
and `indexed` select their respective views. Apply the zero-based offset to
the selected view. A zero count requests 100, the maximum is 1,000, and the
exclusive end must fit a signed 64-bit integer after defaulting. A short or
empty result ends that view. Wire preserves hosted order, exact UTF-8 named
keys, absolute decimal indexed names, and mutable and parameter flags.

Locals, frame locals, children and both evaluate results carry the same
semantic description. Each absent count is unknown. Each present count is
exact and nonnegative, including zero. When both counts are explicitly zero,
the reference must be zero. A summary-only value may report a positive count
with reference zero.

| Failure | gRPC status | Portable classification |
| --- | --- | --- |
| Unknown filter or invalid range | InvalidArgument | ErrInvalidVariablePage |
| Zero or unrepresentable request reference | InvalidArgument | ErrInvalidValueReference |
| Unknown or expired reference at a live stop | NotFound | ErrInvalidValueReference |
| Recognized view unavailable | Unimplemented | errors.ErrUnsupported |
| Caller cancellation or deadline | Canceled or DeadlineExceeded | Corresponding context sentinel |
| Inspection outside a stop | FailedPrecondition | Wire invalid state |
| Hosted malformed or overlong page | Internal | Internal runtime failure |
| Page exceeds the outbound byte budget | ResourceExhausted | Transport status |

The three portable inspection errors carry distinct ErrorDetail categories.
A bare gRPC status does not establish their identity. Core's handle-budget
error is specific to Core. UAPI alpha.22 supplies no exhaustion sentinel, so
Wire applies its sanitized hosted-error fallback.

Hosted publication and transport delivery are separate. Size checks, cancellation
or a failed send can lose a committed reply. Retrying a deliverable range in
the same stop reuses the hosted child handles. A consumer installing handles
from an asynchronous reply must check its own stop generation.

Variables responses use identity compression, including for gzip requests.
Wire selects it before host middleware can send headers. The complete protobuf
payload, including field overhead, can use the full outbound byte limit.

## Sources, parameters, output, and diagnostics

`Source.name` and `Location.source_name` are semantic source names, not
filesystem paths. Lines are one-based, columns are zero-based, and span offsets
are non-negative producer-defined units. Wire preserves source content, names,
ranges, and spans without interpreting the source name or span unit.

Parameters are limited to null, bool, signed `int64`, finite protobuf `double`,
string, bytes, arrays, and string-keyed objects, nested to the configured Wire
limit. Integer and floating-point representations remain distinct. Protobuf
JSON renders 64-bit integers as decimal strings and finite doubles as JSON
numbers; although protobuf JSON has spellings for `NaN` and infinities, Wire
rejects those values on both client encoding and server decoding.

Execution and debugger completion preserve Unified API encoded output exactly:
metadata plus encoded bytes, delivered in output frames. Wire never interprets the bytes as runtime values.

The handwritten Go adapters use `pkg/execution`, `pkg/debugger`, and
`pkg/failure` for shared Wire semantics, without protocol resource IDs.
Host identity is configured with `server.RuntimeIdentity`; its protobuf shape
is unchanged. Each logical connection owns its server resource store; resource
IDs are resolved only within that store.
The public client projects execution and debugging onto canonical Universal
API interfaces and events; Wire snapshots and watch streams remain private to
its implementation. The adapters copy mutable output, diagnostic, range, and
breakpoint data at ownership and delivery boundaries and validate every state,
event-kind, and failure-category enum explicitly in both directions.

Only typed `diagnostics.Diagnostics` values cross the boundary. Wire never
parses runtime error strings. Each diagnostic preserves kind, message, source
name and content, ordered annotations, primary markers, ranges, hint, and note.
Immediate errors carry `DiagnosticSet` as a separate gRPC status detail beside
`ErrorDetail`. Asynchronous failures carry it in `Failure.diagnostic_set`.
Summary messages remain sanitized, and arbitrary causes, panic values, stacks,
and implementation error text never cross the protocol.

## Complete retained-surface audit

The following tables cover every retained service, RPC, message, enum, oneof,
and field. Rows that list several fields classify each listed field.

### Runtime and common failure data

| Symbol | Class | Fields or contract |
| --- | --- | --- |
| service `RuntimeService` | A/B/C | Logical connection lifecycle and direct hosted Runtime invocation. |
| RPC `Run` | A/B/C | Creates one connection-owned Execution that invokes hosted `api.Runtime.Run`. |
| `RunRequest` | A/B/C | `connection_id=1`, `source=2`, optional `parameters=3`, requested `output_content_type=4`, optional `fs_root=5`, `output_content_type_set=6`. |
| `RunResponse` | B/C | Required running `execution=1`. |
| RPC `Connect` | A/B/C | `ConnectRequest` to streaming `ConnectResponse`; creates and signals one logical connection. |
| RPC `CloseConnection` | B/C | Explicit connection teardown and empty acknowledgement. |
| `ConnectionId` | B | `value=1`, opaque and non-empty. |
| `ProtocolInfo` | C | `name=1`, `version=2`; identifies Wire, not the runtime. |
| `RuntimeIdentity` | C | Host-supplied `name=1`, optional `version=2`, optional `instance_id=3`. |
| `ConnectRequest` | C | Required `output_framing_version=2` (1) and `protocol_version=3` ("v2"). |
| `ConnectResponse` | A/B/C | `connection_id=3` (B), `protocol=4` (C), optional `runtime_identity=5` (C), optional opaque bytes `runtime_version=6` (A/C); framing version `output_framing_version=7`; sent once. Runtime version presence and framing version 1 are required. |
| `CloseConnectionRequest` | B/C | `connection_id=1`. |
| `CloseConnectionResponse` | C | Empty acknowledgement. |
| enum `ErrorCategory` | A/B/C | `UNSPECIFIED=0`; compilation `2`, execution `3`; Plan `4`, Execution `5`, DebugSession `6`, Connection `7`, Session `16` not found; invalid state `8`; internal runtime boundary `10`; watcher lag `11`; breakpoint not found `15`, invalid variable page `17`, invalid reference `18`, unsupported inspection view `19`. |
| `ErrorDetail` | C | `category=1`; separate gRPC status detail for non-native Wire categories. |
| `DiagnosticAnnotation` | A/C | `range=1`, `message=2`, `primary=3`. |
| `Diagnostic` | A/C | `kind=1`, `message=2`, `hint=3`, `note=4`, `source=7`, ordered `annotations=8`. |
| `DiagnosticSet` | A/C | Ordered `diagnostics=1`; transport wrapper for `diagnostics.Diagnostics`. |
| `Output` | A/C | Deprecated inline `content_type=1`, `content=2`; descriptor `metadata=3`. |
| `Failure` | A/C | `category=1`, sanitized `message=2`, optional `diagnostic_set=4`. |

### Source model

| Symbol | Class | Fields or contract |
| --- | --- | --- |
| `Source` | A/C | Required `content=1`, semantic `name=3`. |
| `Position` | A/C | One-based `line=1`, zero-based `column=2`. |
| `Span` | A/C | Producer-defined `start=1`, `end=2`, with `0 <= start <= end`. |
| `Location` | A/C | Semantic `source_name=1`, required `position=2`. |
| `Range` | A/C | Required `location=1`, `span=2`. |

### Plans

| Symbol | Class | Fields or contract |
| --- | --- | --- |
| service `PlanService` | A/B/C | Remote creation and ownership of reusable Unified API plans. |
| RPC `Compile` | A/B/C | Creates a normal Plan from `CompileRequest`; returns `CompileResponse`. |
| RPC `CompileDebug` | A/B/C | Creates a debug Plan from `CompileDebugRequest`; returns `CompileDebugResponse`. |
| RPC `ReleasePlan` | B/C | Releases the Plan and descendants. |
| `PlanId` | B | `value=1`, scoped to the owning connection. |
| enum `OptimizationLevel` | A/C | `UNSPECIFIED=0`, `NONE=1`, `BASIC=2`, `FULL=3`, `AGGRESSIVE=4`; unspecified preserves runtime default. |
| `CompileOptions` | A/C | `optimization_level=2`. |
| `Plan` | A/B/C | `id=1`, ordered parameter names `parameters=2`. |
| `CompileRequest` | A/B/C | `connection_id=1`, `source=2`, optional `options=3`. |
| `CompileResponse` | B/C | Required `plan=1`; compile diagnostics use status details. |
| `CompileDebugRequest` | A/B/C | `connection_id=1`, `source=2`, optional `options=3`. |
| `CompileDebugResponse` | B/C | Required `plan=1`. |
| `ReleasePlanRequest` | B/C | `connection_id=1`, `plan_id=2`. |
| `ReleasePlanResponse` | C | Empty acknowledgement. |

### Parameter values

| Symbol | Class | Fields or contract |
| --- | --- | --- |
| `Value` | C | Oneof `value` contains exactly one portable representation. |
| oneof `Value.value` | C | `null_value=1`, `boolean_value=2`, signed `integer_value=3`, finite `float_value=4`, `string_value=5`, `binary_value=6`, `array_value=10`, `object_value=11`. |
| `ArrayValue` | C | Ordered `values=1`. |
| `ObjectValue` | C | String-keyed map `fields=1`; empty keys are invalid. |
| `Parameters` | C | Non-empty names mapped through `values=1`. |

### Executions

| Symbol | Class | Fields or contract |
| --- | --- | --- |
| service `ExecutionService` | A/B/C | Creates, controls, releases, and watches asynchronous operations. |
| RPC `Execute` | A/B/C | Creates one asynchronous session and immediately returns its running snapshot. |
| RPC `RunSession` | A/B/C | Creates one Execution for a durable Session run; overlapping runs are invalid state. |
| RPC `CancelExecution` | A/B/C | Requests cancellation; does not release. |
| RPC `ReleaseExecution` | B/C | Commits cancellation and cleanup. |
| RPC `WatchExecution` | B/C | Non-owning ordered snapshot stream. |
| `ExecutionId` | B | `value=1`, scoped to the owning connection. |
| enum `ExecutionState` | A/C | `UNSPECIFIED=0`, `RUNNING=1`, `COMPLETED=2`, `FAILED=3`, `CANCELLED=4`. |
| `Execution` | A/B/C | `id=1`, discriminator `state=3`, deprecated unused `output=4`, optional `failure=5`, `metadata=6`. |
| `WatchExecutionResponse` | B/C | Positive monotonic `sequence=2`, complete `execution=8`. |
| `ExecuteRequest` | A/B/C | `connection_id=1`, `plan_id=2`, optional `parameters=3`, requested `output_content_type=4`, optional `fs_root=5`, `output_content_type_set=6`. |
| `ExecuteResponse` | B/C | Required running `execution=1`. |
| `RunSessionRequest` | A/B/C | `connection_id=1`, `session_id=2`. |
| `RunSessionResponse` | B/C | Required running `execution=1`. |
| `CancelExecutionRequest` | B/C | `connection_id=1`, `execution_id=2`. |
| `CancelExecutionResponse` | C | Empty acknowledgement. |
| `ReleaseExecutionRequest` | B/C | `connection_id=1`, `execution_id=2`. |
| `ReleaseExecutionResponse` | C | Empty acknowledgement. |
| `WatchExecutionRequest` | B/C | `connection_id=1`, `execution_id=2`. |

### Normal sessions

| Symbol | Class | Fields or contract |
| --- | --- | --- |
| service `SessionService` | A/B/C | Creates and releases durable normal Unified API sessions. |
| RPC `CreateSession` | A/B/C | Calls `api.Plan.NewSession` once and retains the result. |
| RPC `ReleaseSession` | B/C | Rejects new runs, settles child Executions, then closes the hosted Session. |
| `SessionId` | B | `value=1`, opaque and scoped to the owning connection. |
| `Session` | A/B/C | `id=1`. |
| `CreateSessionRequest` | A/B/C | `connection_id=1`, `plan_id=2`, optional `parameters=3`, requested `output_content_type=4`, optional `fs_root=5`, `output_content_type_set=6`. |
| `CreateSessionResponse` | B/C | Required `session=1`. |
| `ReleaseSessionRequest` | B/C | `connection_id=1`, `session_id=2`. |
| `ReleaseSessionResponse` | C | Empty acknowledgement. |

### Debugger

| Symbol | Class | Fields or contract |
| --- | --- | --- |
| service `DebugService` | A/B/C | Creates, controls, inspects, releases, and watches debugger sessions. |
| RPC `CreateDebugSession` | A/B/C | Creates one debugger session from a reusable debug Plan. |
| RPCs `Start`, `Continue`, `Pause` | A/B/C | Unified debugger commands with direct connection/session addressing and empty responses. |
| RPCs `StepOver`, `StepIn`, `StepOut` | A/B/C | Canonical Unified debugger stepping commands; no compatibility RPCs. |
| RPCs `SetBreakpoint`, `DeleteBreakpoint` | A/B/C | Create or delete debugger-owned breakpoints. |
| RPCs `Frames`, `FrameLocals`, `Variables`, `EvaluateFrame` | A/B/C | Stopped-state inspection; frame slice order supplies the frame index. |
| RPC `Terminate` | A/B/C | Terminates execution but retains the remote session. |
| RPC `ReleaseDebugSession` | B/C | Terminates if needed and releases ownership. |
| RPC `WatchDebug` | B/C | Non-owning ordered snapshot stream with created-state replay. |
| `DebugSessionId` | B | `value=1`, scoped to the owning connection. |
| enum `DebugState` | A/C | `UNSPECIFIED=0`, `CREATED=1`, `RUNNING=2`, `STOPPED=3`, `COMPLETED=4`, `FAILED=5`, `TERMINATED=6`. |
| enum `DebugStopReason` | A/C | `UNSPECIFIED=0`, `ENTRY=1`, `BREAKPOINT=2`, `STEP=3`, `PAUSE=4`, `RUNTIME_ERROR=5`. |
| enum `DebugEventKind` | B/C | `UNSPECIFIED=0`, `STARTED=1`, `CONTINUED=2`, `STOPPED=3`, `COMPLETED=4`, `FAILED=5`, `TERMINATED=6`, `CREATED=7`. |
| enum `BreakpointBindingMode` | A/C | `UNSPECIFIED=0`, `NEXT_EXECUTABLE_IN_SOURCE=1`, `EXACT=2`, `NEXT_EXECUTABLE_IN_FUNCTION=3`. |
| `DebugSession` | A/B/C | `id=1`, state `3`, stop reason `4`, ordered hit IDs `6`, completed output `7`, failed/runtime-error failure `8`, stopped range `9`, depth `10`, optional command result `11`. |
| `Breakpoint` | A/C | ID `1`, requested location `8`, optional resolved range `9`, point ID `10`, function ID `11`, binding mode `12`, bound flag `13`, optional signed function ID `14`. |
| `DebugValue` | A/C | Semantic type `1`, display `2`, stop-scoped reference `3`, optional int64 indexed count `4` and named count `5`. |
| `Variable` | A/C | Name `1`, value `2`, mutable flag `3`, parameter flag `4`. |
| `Frame` | A/C | Name `2`, function ID `4`, location `5`, optional signed function ID `6`; list order is the index. |
| `CreateDebugSessionRequest` | A/B/C | `connection_id=1`, `plan_id=2`, optional `parameters=3`, requested `output_content_type=4`, optional `fs_root=5`, `output_content_type_set=6`. |
| `CreateDebugSessionResponse` | B/C | Required created `session=1`. |
| `StartRequest`, `TerminateRequest` | B/C | `connection_id=1`, `debug_session_id=2`. |
| `StartResponse`, `TerminateResponse` | C | Empty acknowledgements. |
| `ContinueRequest`, `PauseRequest`, `StepOverRequest`, `StepInRequest`, `StepOutRequest` | B/C | `connection_id=2`, `debug_session_id=3`; old command field `1` is reserved. |
| `ContinueResponse`, `PauseResponse`, `StepOverResponse`, `StepInResponse`, `StepOutResponse` | C | Empty; old session snapshot field `1` is reserved. |
| `BreakpointOptions` | A/C | `binding_mode=1`; absent/unspecified uses the Unified API default. |
| `SetBreakpointRequest` | A/B/C | `connection_id=1`, `debug_session_id=2`, `location=4`, optional `options=5`. |
| `SetBreakpointResponse` | A/C | Complete `breakpoint=1`. |
| `DeleteBreakpointRequest` | A/B/C | `connection_id=1`, `debug_session_id=2`, positive `breakpoint_id=3`. |
| `DeleteBreakpointResponse` | C | Empty acknowledgement. |
| `FramesRequest` | B/C | `connection_id=1`, `debug_session_id=2`. |
| `FramesResponse` | A/C | Ordered `frames=1`. |
| `FrameLocalsRequest` | A/B/C | `connection_id=1`, `debug_session_id=2`, zero-based `frame_index=3`. |
| `FrameLocalsResponse` | A/C | Ordered `variables=1`. |
| `VariablesRequest` | A/B/C | `connection_id=1`, `debug_session_id=2`, positive stopped-state `reference=3`, optional `page=4`. |
| `VariablePage` | A/C | String `filter=1`, signed int64 `start=2` and `count=3`. An omitted page selects the default first page. |
| `VariablesResponse` | A/C | Ordered `variables=1`. |
| `EvaluateFrameRequest` | A/B/C | `connection_id=1`, `debug_session_id=2`, zero-based `frame_index=3`, `expression=4`. |
| `EvaluateFrameResponse` | A/C | Required `value=1`. |
| `ReleaseDebugSessionRequest` | B/C | `connection_id=1`, `debug_session_id=2`. |
| `ReleaseDebugSessionResponse` | C | Empty acknowledgement. |
| `WatchDebugRequest` | B/C | `connection_id=1`, `debug_session_id=2`. |
| `WatchDebugResponse` | B/C | Positive monotonic `sequence=2`, event `kind=10`, complete `session=11`. |

## Removed surface

### D: implementation leakage

- Ferret-specific build/Git metadata, module-build metadata, runtime module
  inventories, native runtime values, native diagnostic spans/source identities, panic data, and
  arbitrary implementation errors are absent.
- `Capability`, `RuntimeInfo`, `ConnectionOpened`, `ResourceKind`, and
  `DiagnosticSpan` messages/enums are absent.
- Wire does not expose runtime construction, host policies, DAP/LSP concepts,
  listener security, or bytecode nodes. Direct Runtime execution is an
  asynchronous Wire resource rather than a shortcut on `RuntimeService`.

### E: historical artifacts

- `Location.file` was renamed in place to `source_name=1`; the name `file` is
  reserved. Breakpoint enum value 1 is now
  `NEXT_EXECUTABLE_IN_SOURCE`; the old file-specific enum name is reserved.
- Debug RPCs/messages `Next`, `Step`, and `Out` were replaced by `StepOver`,
  `StepIn`, and `StepOut`. RPC and message names cannot be reserved, so
  descriptor tests enforce their absence.
- `VALUE_REFERENCE_NOT_FOUND=13` is removed; its number and name are reserved.
- `Diagnostic` retains compatible fields 1-4, reserves native fields 5/6 and
  names `source_identity`/`spans`, and uses canonical source/annotations at 7/8.
  `Failure` reserves old field 3/name `diagnostics` and uses
  `diagnostic_set=4`. `ErrorDetail` keeps its old diagnostic slot reserved.
- Runtime reservations: Connect response fields 1/2 and names
  `opened`/`closing`; Connect request field 1/name `client_identity`;
  ErrorCategory 1/9/12/13/14 and their removed names; ErrorDetail fields 2-5
  and names `message`/`resource`/`resource_id`/`diagnostics`.
- Source/plan reservations: Source field 2/name `identity`; CompileOptions field
  1/name `debuggable`; Plan field 3/name `debuggable`; CompileResponse field
  2/name `diagnostics`.
- Value reservations: fields 7/8/9 and names `none_value`/`duration_nanos`/
  `datetime_value`/`regexp_value`.
- Execution reservations: parent Plan field 2/name `plan_id`; old watch fields
  1 and 3-7 plus transition names; cancellation-response field 1/name
  `execution`; removed transition wrapper messages.
- Debug reservations: parent Plan fields 2/5 and name `plan_id`; flat
  breakpoint fields 2-7 and names; Frame fields 1/3 and name `index`;
  SetBreakpoint field 3; old command/session fields; old watch fields 1 and
  3-9 plus transition names; removed transition wrappers, `SourceLocation`,
  `OpenDebugSession`, `StartDebug`, and `StopDebug`.

## Unified API gaps and deferred work

Wire does not invent diagnostic severity, a general structured runtime-error
taxonomy, a Unified API declaration of accepted parameter values, runtime
introspection beyond portable `api.Runtime.Version`, or capability negotiation.
Host-supplied `RuntimeIdentity` is not presented as API introspection.

Native Ferret consumer migration, bytecode/node protocols, distributed execution,
and advanced negotiated capabilities remain separate work. The public client
uses the Universal API programming model over private Wire resources. Removing
the lower-level Go facade does not remove protocol operations or add
reconnection, leases, or transport construction.

## Alpha.19 additive contract

`PlanService.ClosePlan` takes `connection_id=1`, `plan_id=2` and returns an empty
acknowledgement. It gates new constructors, waits for admitted creation without
canceling it, closes the hosted plan once, and retains that result. Descendants
survive. `ReleasePlan` remains cascading; connection teardown and disconnect
still reclaim the entire logical scope. Public client runtime Close is deferred
admission closure, not an immediate `CloseConnection` RPC.

The four session-option requests (`RunRequest`, `ExecuteRequest`,
`CreateSessionRequest`, `CreateDebugSessionRequest`) add optional string
`fs_root=5` and boolean `output_content_type_set=6`. An empty root with presence
is forwarded. Nonempty content type implies presence for legacy senders; the
new flag also represents explicit empty content type. Paths and source validity
belong to the hosted runtime. A missing Source message is structurally invalid;
an empty name/content within a present Source is forwarded unchanged.

`Breakpoint.signed_function_id=14` and `Frame.signed_function_id=6` are optional
signed int64 fields. Readers prefer them when present, including -1 (`NoFunction`).
Writers also populate legacy unsigned IDs for nonnegative values. Existing field
numbers, names, and reservations are preserved. Output message absence is nil
output, distinct from a present empty Output. Output can accompany failure.

| New debugger surface | Fields and semantics |
| --- | --- |
| `ReplaceBreakpoints` | Request: connection 1, debugger 2, source name 3, ordered requests 4. Response: ordered breakpoints 1. Each request has position 1 and options 2. One atomic hosted call; empty source selects launched source; empty requests clear it. |
| `Breakpoints` | Request: connection 1, debugger 2. Response: detached ID-ordered breakpoints 1, including after hosted termination until release. |
| `Locals` | Request: connection 1, debugger 2. Response: variables 1; directly invokes default-frame operation. |
| `Evaluate` | Request: connection 1, debugger 2, expression 3. Response: value 1; directly invokes default-frame operation. |
| `RunCommand` | Server stream. Request: connection 1, debugger 2, command 3. Response: result 1, followed by output_frame 2 when content is present. Commands are Start, Continue, StepIn, StepOver, StepOut; unspecified is invalid. |
| `DebugCommandResult` | Optional canonical event 1, independent sanitized command failure 2, context failure 3. |
| `DebugResultEvent` | Reason 1, range 2, depth 3, hit IDs 4, optional output 5, event failure 6, context failure 7. |
| `ContextFailure` | Unspecified, cancelled, or deadline exceeded; preserves context identity independently of generic failures. |

Start sends one result and keeps its stream open for the execution lifetime after
a stop. Resume streams finish after their result. Canceling either reaches the
hosted context but never releases the debugger. Explicit Close terminates and
settles commands. Existing asynchronous commands and non-owning watches remain;
`DebugSession.command_result=11` also exposes the independent event/error envelope
to asynchronous consumers. The Go client requires the new path and does not
silently fall back. Mutation replies can be lost after publication; Wire never
undoes the published set. Limits apply to the resulting set across all sources.
`SetBreakpointRequest.options` absence selects `SetBreakpoint`; presence selects
`SetBreakpointAt`, including explicitly default options.

RunCommand allows at most `MaxWatchersPerResource + 1` live streams per debugger
(the extra slot permits retained Start plus a resume at the minimum limit).
Reservations remain charged until the stream handler exits. A debugger poisoned
by an implementation panic is closed and never reused for final enumeration;
the sanitized poisoning error is retained instead.

## Alpha.20 metadata adoption

Connect contains four independently owned concepts:

| Field | Owner and meaning |
| --- | --- |
| `connection_id` | Wire logical resource/lifecycle identity |
| `protocol` | Wire protocol name/version |
| `runtime_version` | Exact opaque version of the hosted `api.Runtime` implementation |
| `runtime_identity` | Optional host-supplied application/instance identity |

`runtime_version` is a UAPI projection (class A), encoded as optional bytes field
6. Bytes preserve the opaque UAPI value exactly without requiring valid UTF-8.
The server invokes hosted `Runtime.Version(ctx)` once per handshake and always
sets presence, including for an empty result. Failure or panic prevents a
successful handshake and reclaims the logical connection; existing context status
mapping and runtime-error sanitization apply. `runtime_version` is independent of
`runtime_identity.version`; neither derives from or overwrites the other.

Alpha.20 clients reject absent runtime version as an invalid Connect handshake.
Older protobuf readers can ignore the additive field. The client retains the value
as `api.Version` and serves `Version(ctx)` locally, including after cleanup.
Field 6 is introduced by the alpha.20 adoption; its generated Go field and
getter use `[]byte`. ProtoJSON represents its value as base64.

Normal and debug compilation call hosted `Plan.Params(ctx)` with the existing
allocation context. Ordered parameter names still cross through `Plan.parameters=2`
as an eager snapshot. Metadata failure closes the unpublished hosted plan and
joins cleanup errors; successful empty metadata is valid. Client `Params(ctx)`
returns a detached snapshot locally, including after cleanup. Both cached metadata
methods require non-nil contexts and preserve cancellation/deadline identities.
No Version or Params RPC, general introspection, or capability negotiation is added.

## Alpha.21 chunked output

Connect requires `output_framing_version=1` in the request and response. Missing or
incompatible versions fail before work allocation. Existing field numbers and
reservations remain intact; deprecated inline payload fields are never populated.
This additive schema intentionally breaks buffered peer behavior.

`ReadExecutionOutput` is the sole new RPC. Its request uses `connection_id=1` and
`execution_id=2`; responses contain `OutputFrame frame=1`. Allocation, cancellation,
release and watches remain separate. Exactly one reader may claim an execution,
including before preparation finishes. Canceling this stream abandons its output;
canceling WatchExecution remains non-owning.

`OutputMetadata` holds `content_type=1`, `length=2` (int64), and `length_known=3`.
Each `OutputFrame` is a oneof: `header=1`, `chunk=2`, `terminal=3`. A transfer starts
with exactly one header, follows with zero or more ordered chunks, and ends with
exactly one terminal. Terminal fields are actual `transferred_bytes=1`, sanitized
`failure=2`, `cancelled=3`, and `deadline_exceeded=4`. Context identities remain
independent of any accompanying failure. EOF before terminal is a transfer error;
duplicate headers, bad ordering, accounting mismatches, and otherwise successful
known-length mismatches are rejected. Advertised length never drives preallocation.
No chunk means absent content; an empty chunk establishes present empty content.

Chunks target 64 KiB and shrink for the configured outbound message limit including
framing overhead. ReadExecutionOutput, RunCommand, and WatchDebug responses always
use identity compression, even when requests use gzip. Wire selects it before
host middleware runs, so early response headers preserve the same budget. Host
middleware must not override this response-compression policy. Identity avoids
compressor expansion and extra sizing work at the cost of potentially more
network bytes. Metadata, semantic envelopes and terminal frames also must fit
that limit; an envelope or minimum chunk that cannot fit fails with
ResourceExhausted before Send. A failed Send is never retried. A payload may exceed
4 MiB or any individual message limit; there is no aggregate cap. This transport protocol does not require incremental query evaluation.

RunCommand emits its semantic result, then `output_frame=2` messages when its event
has content. WatchDebug emits a semantic envelope, then `output_frame=12` messages.
Frame-only messages carry no result, session, kind or sequence. Frames never enter
debugger event queues or consume semantic sequence numbers. Snapshot and command
result descriptors referring to the same content transfer that payload once per
envelope. Present content always includes a chunk, even when empty. Terminal replay
uses the retained content until ReleaseDebugSession. Independent observers receive
independent framed copies; reconstructed client content survives release.

A debugger event is exposed only after the full transfer is validated. A hosted
partial result with errors remains valid detached content if its transfer completes.
Transport failure prevents publication and is joined with errors from the already
received semantic envelope. Start's retained stream lifetime remains unchanged.
