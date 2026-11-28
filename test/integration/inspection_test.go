package integration_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/MontFerret/api"
	"github.com/MontFerret/api/debugger"
	"github.com/MontFerret/wire/client"
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
	"github.com/MontFerret/wire/server"
	"github.com/MontFerret/wire/test/integration/harness"
)

func stoppedSpy(t *testing.T, behavior harness.DebuggerBehavior, options ...server.Option) (*harness.Harness, debugger.Session) {
	t.Helper()
	h := harness.New(t, harness.WithBehavior(harness.RuntimeBehavior{Plan: harness.PlanBehavior{Debugger: behavior}}), harness.WithServerOptions(options...))

	return h, startInspectionSession(t, h, h.Runtime())
}

func startInspectionSession(t *testing.T, h *harness.Harness, rt api.Runtime) debugger.Session {
	t.Helper()

	plan, err := rt.CompileDebug(h.Context(), api.NewAnonymousSource("query"))
	if err != nil {
		t.Fatal(err)
	}

	h.Own(plan)

	session, err := plan.NewDebugSession(h.Context())
	if err != nil {
		t.Fatal(err)
	}

	h.Own(session)

	if _, err := session.Start(h.Context()); err != nil {
		t.Fatal(err)
	}

	return session
}

func TestVariablePageRoundTrip(t *testing.T) {
	type request struct {
		ref  debugger.ValueReference
		page debugger.VariablePage
	}
	requests := make(chan request, 10)
	value := debugger.Value{Type: "集合", Display: "Object(9)", NamedCount: proto.Int64(9), IndexedCount: proto.Int64(0)}
	variable := debugger.Variable{Name: " .0 � ", Value: value, Mutable: true, Param: true}
	h, s := stoppedSpy(t, harness.DebuggerBehavior{
		Bindings: func(int) []debugger.Variable { return []debugger.Variable{variable} },
		Evaluate: func(context.Context, int, string) (debugger.Value, error) { return value, nil },
		Variables: func(_ context.Context, ref debugger.ValueReference, page debugger.VariablePage) ([]debugger.Variable, error) {
			requests <- request{ref, page}

			return []debugger.Variable{variable}, nil
		},
	})
	for _, input := range []debugger.VariablePage{
		{}, {Filter: debugger.VariableFilterIndexed, Start: math.MaxInt64 - 1, Count: 1},
		{Filter: debugger.VariableFilterNamed, Count: 1000},
	} {
		got, err := s.Variables(h.Context(), 17, input)
		if err != nil || !reflect.DeepEqual(got, []debugger.Variable{variable}) {
			t.Fatalf("page = %+v, %v", got, err)
		}

		normalized, err := input.Normalize()
		if err != nil {
			t.Fatal(err)
		}

		if req := harness.Await(t, requests); req != (request{17, normalized}) {
			t.Fatalf("hosted request = %+v", req)
		}
	}

	for _, input := range []debugger.VariablePage{{Filter: "all"}, {Start: -1}, {Count: -1}, {Count: 1001}, {Start: math.MaxInt64}, {Start: math.MaxInt64 - 5, Count: 6}} {
		if page, err := s.Variables(h.Context(), 17, input); page != nil || !errors.Is(err, debugger.ErrInvalidVariablePage) {
			t.Fatalf("invalid page %+v = %v, %v", input, page, err)
		}
	}

	for _, ref := range []debugger.ValueReference{0, -1} {
		if page, err := s.Variables(h.Context(), ref, debugger.VariablePage{}); page != nil || !errors.Is(err, debugger.ErrInvalidValueReference) {
			t.Fatalf("invalid reference %d = %v, %v", ref, page, err)
		}
	}

	if len(requests) != 0 {
		t.Fatal("extra hosted Variables calls")
	}

	for _, read := range []func(context.Context) ([]debugger.Variable, error){
		s.Locals,
		func(ctx context.Context) ([]debugger.Variable, error) { return s.FrameLocals(ctx, 0) },
	} {
		got, err := read(h.Context())
		if err != nil || !reflect.DeepEqual(got, []debugger.Variable{variable}) {
			t.Fatalf("bindings = %+v, %v", got, err)
		}
	}

	for _, read := range []func(context.Context) (debugger.Value, error){
		func(ctx context.Context) (debugger.Value, error) { return s.Evaluate(ctx, "x") },
		func(ctx context.Context) (debugger.Value, error) { return s.EvaluateFrame(ctx, 0, "x") },
	} {
		got, err := read(h.Context())
		if err != nil || !reflect.DeepEqual(got, value) {
			t.Fatalf("evaluation = %+v, %v", got, err)
		}
	}
}

func TestHostedVariablePageFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cause  error
		values []debugger.Variable
		code   codes.Code
	}{
		{"invalid page", debugger.ErrInvalidVariablePage, nil, codes.InvalidArgument},
		{"expired reference", debugger.ErrInvalidValueReference, nil, codes.NotFound},
		{"unsupported", errors.ErrUnsupported, nil, codes.Unimplemented},
		{"canceled", context.Canceled, nil, codes.Canceled},
		{"deadline", context.DeadlineExceeded, nil, codes.DeadlineExceeded},
		{"too many", nil, make([]debugger.Variable, 3), codes.Internal},
		{"expandable empty value", nil, []debugger.Variable{{Name: "first"}, {Value: debugger.Value{
			Reference: 7, NamedCount: proto.Int64(0), IndexedCount: proto.Int64(0),
		}}}, codes.Internal},
		{"negative reference", nil, []debugger.Variable{{Value: debugger.Value{Reference: -1}}}, codes.Internal},
		{"negative count", nil, []debugger.Variable{{Value: debugger.Value{NamedCount: proto.Int64(-1)}}}, codes.Internal},
		{"malformed name", nil, []debugger.Variable{{Name: "\xff"}}, codes.Internal},
		{"malformed display", nil, []debugger.Variable{{Value: debugger.Value{Display: "\xff"}}}, codes.Internal},
		{"malformed type", nil, []debugger.Variable{{Value: debugger.Value{Type: "\xff"}}}, codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, s := stoppedSpy(t, harness.DebuggerBehavior{Variables: func(_ context.Context, _ debugger.ValueReference, p debugger.VariablePage) ([]debugger.Variable, error) {
				if p.Filter == debugger.VariableFilterIndexed {
					return []debugger.Variable{{Name: "0"}}, nil
				}

				if tc.cause != nil {
					return []debugger.Variable{{Name: "partial"}}, fmt.Errorf("private provider: %w", tc.cause)
				}

				return tc.values, nil
			}})

			got, err := s.Variables(h.Context(), 1, debugger.VariablePage{Count: 2})
			if got != nil || status.Code(err) != tc.code || tc.cause != nil && !errors.Is(err, tc.cause) || strings.Contains(err.Error(), "private") {
				t.Fatalf("failure = %+v, %v", got, err)
			}

			got, err = s.Variables(h.Context(), 1, debugger.VariablePage{Filter: debugger.VariableFilterIndexed})
			if err != nil || len(got) != 1 || got[0].Name != "0" {
				t.Fatalf("filtered retry = %+v, %v", got, err)
			}
		})
	}
}

// Inject at the decoded server boundary so a valid public client cannot mask missing checks.
func TestWireVariablePageValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		page  *wirev1.VariablePage
		ref   uint64
		cause error
	}{
		{"omitted", nil, 1, nil}, {"empty", &wirev1.VariablePage{}, 1, nil},
		{"filter", &wirev1.VariablePage{Filter: "any"}, 1, debugger.ErrInvalidVariablePage},
		{"start", &wirev1.VariablePage{Start: -1}, 1, debugger.ErrInvalidVariablePage},
		{"count", &wirev1.VariablePage{Count: -1}, 1, debugger.ErrInvalidVariablePage},
		{"maximum", &wirev1.VariablePage{Count: 1001}, 1, debugger.ErrInvalidVariablePage},
		{"default overflow", &wirev1.VariablePage{Start: math.MaxInt64 - 99}, 1, debugger.ErrInvalidVariablePage},
		{"overflow", &wirev1.VariablePage{Start: math.MaxInt64 - 1, Count: 2}, 1, debugger.ErrInvalidVariablePage},
		{"zero reference", nil, 0, debugger.ErrInvalidValueReference}, {"reference overflow", nil, uint64(math.MaxInt) + 1, debugger.ErrInvalidValueReference},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inject := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
				if r, ok := req.(*wirev1.VariablesRequest); ok {
					r.Page = tc.page
					r.Reference = tc.ref
				}

				return next(ctx, req)
			}
			var calls atomic.Int32
			h, s := stoppedSpy(t, harness.DebuggerBehavior{Variables: func(_ context.Context, _ debugger.ValueReference, p debugger.VariablePage) ([]debugger.Variable, error) {
				calls.Add(1)

				if p != (debugger.VariablePage{Count: 100}) {
					return nil, errors.New("default was not normalized")
				}

				return nil, nil
			}}, server.WithUnaryInterceptors(inject))

			got, err := s.Variables(h.Context(), 1, debugger.VariablePage{})
			if tc.cause == nil {
				if err != nil || len(got) != 0 || calls.Load() != 1 {
					t.Fatalf("default = %+v, %v, calls %d", got, err, calls.Load())
				}
			} else if got != nil || !errors.Is(err, tc.cause) || status.Code(err) != codes.InvalidArgument || calls.Load() != 0 {
				t.Fatalf("invalid = %+v, %v, calls %d", got, err, calls.Load())
			}
		})
	}
}

type gzipVariablesConn struct{ grpc.ClientConnInterface }

func (c gzipVariablesConn) Invoke(ctx context.Context, method string, req, reply any, opts ...grpc.CallOption) error {
	if method == wirev1.DebugService_Variables_FullMethodName {
		opts = append(opts, grpc.UseCompressor(gzip.Name))
	}

	return c.ClientConnInterface.Invoke(ctx, method, req, reply, opts...)
}

func TestVariableResponseBudget(t *testing.T) {
	// A short, incompressible ASCII key makes gzip framing expand this protobuf.
	key := make([]byte, 256)
	random := rand.NewPCG(17, 29)
	for i := range key {
		key[i] = byte(random.Uint64() & 0x7f)
	}

	name := string(key)
	size := proto.Size(&wirev1.VariablesResponse{Variables: []*wirev1.Variable{
		{Name: "a", Value: &wirev1.DebugValue{}}, {Name: name, Value: &wirev1.DebugValue{}},
	}})
	earlyHeaders := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if info.FullMethod == wirev1.DebugService_Variables_FullMethodName {
			if err := grpc.SendHeader(ctx, metadata.Pairs("early", "true")); err != nil {
				return nil, err
			}
		}

		return next(ctx, req)
	}
	behavior := harness.DebuggerBehavior{Variables: func(_ context.Context, _ debugger.ValueReference, page debugger.VariablePage) ([]debugger.Variable, error) {
		children := []debugger.Variable{{Name: "a"}, {Name: name}}

		return children[:min(page.Count, int64(len(children)))], nil
	}}
	for _, delta := range []int{-1, 0} {
		limits := server.DefaultLimits()
		limits.MaxOutboundMessageBytes = size + delta
		h := harness.New(t, harness.WithBehavior(harness.RuntimeBehavior{Plan: harness.PlanBehavior{Debugger: behavior}}),
			harness.WithServerOptions(server.WithLimits(limits), server.WithUnaryInterceptors(earlyHeaders)))

		rt, err := client.From(h.Context(), gzipVariablesConn{h.Faults()})
		if err != nil {
			t.Fatal(err)
		}

		h.Own(rt)
		s := startInspectionSession(t, h, rt)

		got, err := s.Variables(h.Context(), 1, debugger.VariablePage{Count: 2})
		if delta == 0 {
			if err != nil || len(got) != 2 || got[1].Name != name {
				t.Fatalf("exact size = %v, %v", got, err)
			}
		} else if got != nil || status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("one byte over = %v, %v", got, err)
		}

		got, err = s.Variables(h.Context(), 1, debugger.VariablePage{Count: 1})
		if err != nil || len(got) != 1 || got[0].Name != "a" {
			t.Fatalf("smaller page = %v, %v", got, err)
		}
	}
}

func TestVariablePageCloseAfterPublication(t *testing.T) {
	for _, mode := range []string{"release after close", "hold until canceled"} {
		t.Run(mode, func(t *testing.T) {
			h, s := stoppedSpy(t, harness.DebuggerBehavior{})
			gate := h.Faults().Arm(wirev1.DebugService_Variables_FullMethodName, harness.Deliver)
			defer gate.Deliver()

			type result struct {
				page []debugger.Variable
				err  error
			}
			done := make(chan result, 1)
			go func() {
				page, err := s.Variables(h.Context(), 9, debugger.VariablePage{})
				done <- result{page, err}
			}()
			harness.Await(t, gate.Committed)

			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			if mode == "release after close" {
				gate.Deliver()
			}

			got := harness.Await(t, done)
			if got.page != nil || !errors.Is(got.err, context.Canceled) {
				t.Fatalf("closed during delivery = %v, %v", got.page, got.err)
			}

			if page, err := s.Variables(h.Context(), 9, debugger.VariablePage{}); page != nil || !errors.Is(err, client.ErrClosed) {
				t.Fatalf("read after close = %v, %v", page, err)
			}
		})
	}
}

func TestVariablePageCountPresence(t *testing.T) {
	children := []debugger.Variable{
		{Value: debugger.Value{Reference: 7, IndexedCount: proto.Int64(0)}},
		{Value: debugger.Value{Reference: 8, NamedCount: proto.Int64(0)}},
		{Value: debugger.Value{NamedCount: proto.Int64(0), IndexedCount: proto.Int64(0)}},
		{Value: debugger.Value{NamedCount: proto.Int64(3), IndexedCount: proto.Int64(0)}},
	}
	h, s := stoppedSpy(t, harness.DebuggerBehavior{Variables: func(context.Context, debugger.ValueReference, debugger.VariablePage) ([]debugger.Variable, error) {
		return children, nil
	}})

	got, err := s.Variables(h.Context(), 1, debugger.VariablePage{})
	if err != nil || !reflect.DeepEqual(got, children) {
		t.Fatalf("child descriptions = %+v, %v", got, err)
	}
}

func TestVariablePageOperationLifetime(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline", "close", "disconnect"} {
		t.Run(mode, func(t *testing.T) {
			block := harness.NewBlock(t)
			var calls atomic.Int32
			h, s := stoppedSpy(t, harness.DebuggerBehavior{Variables: func(ctx context.Context, _ debugger.ValueReference, _ debugger.VariablePage) ([]debugger.Variable, error) {
				if calls.Add(1) == 1 {
					// Even a hosted implementation returning success after cancellation must not publish.
					_ = block.Wait(ctx)
				}

				return []debugger.Variable{{Name: "0"}}, nil
			}})
			ctx, cancel := context.WithCancel(h.Context())

			if mode == "deadline" {
				cancel()
				ctx, cancel = context.WithTimeout(h.Context(), 500*time.Millisecond)
			}

			defer cancel()
			read := make(chan error, 1)
			go func() {
				got, err := s.Variables(ctx, 1, debugger.VariablePage{})
				if err != nil && got != nil {
					err = errors.New("partial page after cancellation")
				}

				read <- err
			}()
			harness.Await(t, block.Started)
			switch mode {
			case "close":
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
			case "disconnect":
				if err := h.CloseTransport(); err != nil {
					t.Fatal(err)
				}
			case "cancel":
				cancel()
			}

			err := harness.Await(t, read)
			switch mode {
			case "disconnect":
				if err == nil {
					t.Fatal("read survived disconnect")
				}
			case "deadline":
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			default:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			}

			harness.Await(t, block.Cancelled)

			if mode == "cancel" || mode == "deadline" {
				if got, err := s.Variables(h.Context(), 1, debugger.VariablePage{}); err != nil || len(got) != 1 {
					t.Fatalf("retry = %v, %v", got, err)
				}
			}
		})
	}
}

func TestVariablePageSerializesResume(t *testing.T) {
	block := harness.NewBlock(t)
	stepArrived := make(chan struct{})
	observe := func(host any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		if info.FullMethod == wirev1.DebugService_RunCommand_FullMethodName {
			select {
			case <-block.Started:
				close(stepArrived)
			default:
				// The initial Start precedes inspection.
			}
		}

		return next(host, stream)
	}
	h, s := stoppedSpy(t, harness.DebuggerBehavior{
		Variables: func(ctx context.Context, _ debugger.ValueReference, _ debugger.VariablePage) ([]debugger.Variable, error) {
			return nil, block.Wait(ctx)
		},
	}, server.WithStreamInterceptors(observe))
	read := make(chan error, 1)
	go func() { _, err := s.Variables(h.Context(), 1, debugger.VariablePage{}); read <- err }()
	harness.Await(t, block.Started)
	stepped := make(chan error, 1)
	go func() { _, err := s.StepOver(h.Context()); stepped <- err }()
	harness.Await(t, stepArrived)
	block.Release()

	if err := harness.Await(t, read); err != nil {
		t.Fatal(err)
	}

	if err := harness.Await(t, stepped); err != nil {
		t.Fatal(err)
	}

	var order []string
	for _, call := range h.RuntimeSpy().Recorder().Snapshot().Calls {
		if call.Method == "VariablesFinished" || call.Method == "StepOver" {
			order = append(order, call.Method)
		}
	}

	if !slices.Equal(order, []string{"VariablesFinished", "StepOver"}) {
		t.Fatalf("hosted call order = %v", order)
	}
}

func TestRemoteVariablePageValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply *wirev1.VariablesResponse
	}{
		{"too many", &wirev1.VariablesResponse{Variables: []*wirev1.Variable{
			{Value: &wirev1.DebugValue{}}, {Value: &wirev1.DebugValue{}}, {Value: &wirev1.DebugValue{}},
		}}},
		{"expandable empty value", &wirev1.VariablesResponse{Variables: []*wirev1.Variable{
			{Name: "first", Value: &wirev1.DebugValue{}}, {Value: &wirev1.DebugValue{Reference: 7, NamedCount: proto.Int64(0), IndexedCount: proto.Int64(0)}},
		}}},
		{"missing value", &wirev1.VariablesResponse{Variables: []*wirev1.Variable{{}}}},
		{"negative count", &wirev1.VariablesResponse{Variables: []*wirev1.Variable{{Value: &wirev1.DebugValue{IndexedCount: proto.Int64(-1)}}}}},
		{"reference width", &wirev1.VariablesResponse{Variables: []*wirev1.Variable{{Value: &wirev1.DebugValue{Reference: uint64(math.MaxInt) + 1}}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replace := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
				if info.FullMethod == wirev1.DebugService_Variables_FullMethodName {
					return tc.reply, nil
				}

				return next(ctx, req)
			}
			h, s := stoppedSpy(t, harness.DebuggerBehavior{}, server.WithUnaryInterceptors(replace))

			got, err := s.Variables(h.Context(), 1, debugger.VariablePage{Count: 2})
			if got != nil || err == nil || errors.Is(err, debugger.ErrInvalidValueReference) || errors.Is(err, debugger.ErrInvalidVariablePage) {
				t.Fatalf("malformed response = %+v, %v", got, err)
			}
		})
	}
}
