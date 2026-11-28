package server_test

import (
	"context"
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/MontFerret/api"
	"github.com/MontFerret/api/diagnostics"
	"github.com/MontFerret/api/source"
	"github.com/MontFerret/wire/client"
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
	"github.com/MontFerret/wire/internal/testoutput"
	"github.com/MontFerret/wire/pkg/failure"
	"github.com/MontFerret/wire/server"
)

type integrationEnv struct {
	server          *server.Server
	listener        *bufconn.Listener
	conn            *grpc.ClientConn
	client          api.Runtime
	serveErr        chan error
	shutdown        bool
	transportClosed bool
}

func TestUnifiedRuntimeCompileExecuteAndBorrowedOwnership(t *testing.T) {
	outputBytes := []byte(`{"runtime":"unified"}`)
	plan := &apiPlanSpy{
		params: []string{"input"},
		newSession: func(context.Context, apiSessionOptions) (api.Session, error) {
			return &apiSessionSpy{run: func(context.Context) (*api.Content, error) {
				return &api.Content{Metadata: api.Metadata{ContentType: "application/json"}, Data: outputBytes}, nil
			}}, nil
		},
	}
	runtime := &apiRuntimeSpy{compile: func(context.Context, api.Source, bool) (api.Plan, error) {
		return plan, nil
	}}
	env := newIntegrationEnv(t, runtime, server.WithRuntimeIdentity(server.RuntimeIdentity{
		Name: "test-host", Version: "1.2.3", InstanceID: "instance-1",
	}))

	streamCtx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	rpc := wirev1.NewRuntimeServiceClient(env.conn)

	stream, err := rpc.Connect(streamCtx, &wirev1.ConnectRequest{ProtocolVersion: "v2", OutputFramingVersion: 1})
	if err != nil {
		t.Fatal(err)
	}

	info, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}

	if info.GetProtocol().GetName() != "ferret.wire" || info.GetProtocol().GetVersion() != "v2" ||
		info.GetRuntimeIdentity().GetName() != "test-host" {
		t.Fatalf("unexpected handshake metadata: %v", info)
	}

	if _, err := rpc.CloseConnection(testContext(t), &wirev1.CloseConnectionRequest{ConnectionId: info.GetConnectionId()}); err != nil {
		t.Fatal(err)
	}

	compiled, err := env.client.Compile(context.Background(), api.Source{
		Name:    "unified.fql",
		Content: "RETURN @input",
	})
	if err != nil {
		t.Fatal(err)
	}

	params, err := compiled.Params(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(params, []string{"input"}) {
		t.Fatalf("unexpected plan parameters: %#v", params)
	}

	parameters := map[string]any{
		"input": map[string]any{
			"none":    nil,
			"boolean": true,
			"integer": int64(7),
			"float":   3.5,
			"string":  "wire",
			"binary":  []byte{1, 2},
			"array":   []any{"one", int64(2)},
		},
	}
	for range 2 {
		session, err := compiled.NewSession(testContext(t), api.WithParams(parameters), api.WithOutputContentType("application/json"))
		if err != nil {
			t.Fatal(err)
		}

		output, err := testoutput.Collect(session.Run(testContext(t)))
		if err != nil {
			t.Fatal(err)
		}

		if output.Metadata.ContentType != "application/json" || string(output.Data) != `{"runtime":"unified"}` {
			t.Fatalf("unexpected output: %#v", output)
		}

		if err := session.Close(); err != nil {
			t.Fatal(err)
		}
	}

	runtime.mu.Lock()
	sources := append([]api.Source(nil), runtime.sources...)
	debug := append([]bool(nil), runtime.debug...)
	runtime.mu.Unlock()

	if len(sources) != 1 || sources[0] != (api.Source{Name: "unified.fql", Content: "RETURN @input"}) || debug[0] {
		t.Fatalf("unexpected compile delegation: %#v %#v", sources, debug)
	}

	plan.mu.Lock()
	options := append([]apiSessionOptions(nil), plan.sessionOptions...)
	plan.mu.Unlock()

	if len(options) != 2 || options[0].contentType != "application/json" || options[1].contentType != "application/json" {
		t.Fatalf("plan was not reusable with expected options: %#v", options)
	}

	assertTransportNeutralParams(t, options[0].params)

	if err := compiled.Close(); err != nil {
		t.Fatal(err)
	}

	if err := env.client.Close(); err != nil {
		t.Fatal(err)
	}

	if err := env.server.Shutdown(testContext(t)); err != nil {
		t.Fatal(err)
	}

	env.shutdown = true
	plan.mu.Lock()
	planCloseCalls := plan.closeCalls
	plan.mu.Unlock()

	if planCloseCalls != 1 {
		t.Fatalf("Wire closed API plan %d times", planCloseCalls)
	}

	runtime.mu.Lock()
	runtimeCloseCalls := runtime.closeCalls
	runtime.mu.Unlock()

	if runtimeCloseCalls != 0 {
		t.Fatalf("Wire closed borrowed API runtime %d times", runtimeCloseCalls)
	}

	if _, err := testoutput.Collect(runtime.Run(context.Background(), api.NewAnonymousSource("RETURN 1"))); err != nil {
		t.Fatalf("borrowed runtime is no longer usable: %v", err)
	}
}

func TestServerShutdownClosesOwnedResourcesWithoutClosingRuntime(t *testing.T) {
	started := make(chan struct{})
	session := &apiSessionSpy{run: func(ctx context.Context) (*api.Content, error) {
		close(started)
		<-ctx.Done()

		return nil, ctx.Err()
	}}
	plan := &apiPlanSpy{newSession: func(context.Context, apiSessionOptions) (api.Session, error) {
		return session, nil
	}}
	runtime := &apiRuntimeSpy{compile: func(context.Context, api.Source, bool) (api.Plan, error) {
		return plan, nil
	}}
	env := newIntegrationEnv(t, runtime)

	compiled, err := env.client.Compile(context.Background(), api.Source{Name: "shutdown.fql", Content: "RETURN 1"})
	if err != nil {
		t.Fatal(err)
	}

	remoteSession, err := compiled.NewSession(testContext(t))
	if err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)
	runCtx := testContext(t)
	go func() {
		_, err := testoutput.Collect(remoteSession.Run(runCtx))
		result <- err
	}()

	select {
	case <-started:
	case <-runCtx.Done():
		t.Fatal("hosted session did not start")
	}

	if err := env.server.Shutdown(testContext(t)); err != nil {
		t.Fatal(err)
	}

	env.shutdown = true

	select {
	case err := <-result:
		if err == nil {
			t.Fatal("shutdown execution unexpectedly succeeded")
		}
	case <-runCtx.Done():
		t.Fatal("remote execution did not settle after shutdown")
	}

	session.mu.Lock()
	sessionCloseCalls := session.closeCalls
	session.mu.Unlock()

	if sessionCloseCalls != 1 {
		t.Fatalf("shutdown closed API session %d times", sessionCloseCalls)
	}

	plan.mu.Lock()
	planCloseCalls := plan.closeCalls
	plan.mu.Unlock()

	if planCloseCalls != 1 {
		t.Fatalf("shutdown closed API plan %d times", planCloseCalls)
	}

	runtime.mu.Lock()
	runtimeCloseCalls := runtime.closeCalls
	runtime.mu.Unlock()

	if runtimeCloseCalls != 0 {
		t.Fatalf("shutdown closed borrowed API runtime %d times", runtimeCloseCalls)
	}

	if _, err := testoutput.Collect(runtime.Run(context.Background(), api.NewAnonymousSource("RETURN 1"))); err != nil {
		t.Fatalf("borrowed runtime is no longer usable: %v", err)
	}
}

func TestNewServerRejectsNilAndTypedNilRuntime(t *testing.T) {
	var typedNil *apiRuntimeSpy
	for name, runtime := range map[string]api.Runtime{
		"nil interface": nil,
		"typed nil":     typedNil,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := server.New(runtime); err == nil || !strings.Contains(err.Error(), "runtime") {
				t.Fatalf("unexpected nil runtime result: %v", err)
			}
		})
	}
}

func TestGenericRuntimeFailuresAreStructuredAndSanitized(t *testing.T) {
	secret := errors.New("runtime compiler secret")
	runtime := &apiRuntimeSpy{compile: func(context.Context, api.Source, bool) (api.Plan, error) {
		return nil, secret
	}}
	env := newIntegrationEnv(t, runtime)
	_, err := env.client.Compile(context.Background(), api.Source{Content: "broken"})

	var wireErr *client.Error
	if !errors.As(err, &wireErr) || wireErr.Category != failure.CategoryCompilation {
		t.Fatalf("unexpected compile error: %v", err)
	}

	if wireErr.Message != "compilation failed" || strings.Contains(wireErr.Message, "secret") || len(wireErr.Diagnostics) != 0 {
		t.Fatalf("runtime details escaped generic fallback: %#v", wireErr)
	}
}

func TestPortableDiagnosticsCrossImmediateAndAsynchronousFailures(t *testing.T) {
	values := testDiagnostics()

	t.Run("compile status", func(t *testing.T) {
		runtime := &apiRuntimeSpy{compile: func(context.Context, api.Source, bool) (api.Plan, error) {
			return nil, errors.Join(errors.New("runtime compiler secret"), values)
		}}
		env := newIntegrationEnv(t, runtime)

		_, err := env.client.Compile(context.Background(), api.Source{Name: "query.fql", Content: "RETURN"})

		var wireErr *client.Error
		if !errors.As(err, &wireErr) || wireErr.Category != failure.CategoryCompilation {
			t.Fatalf("unexpected compile error: %v", err)
		}

		if wireErr.Message != "compilation failed" || strings.Contains(wireErr.Message, "secret") ||
			!reflect.DeepEqual(wireErr.Diagnostics, values) {
			t.Fatalf("portable compile diagnostics changed: %#v", wireErr)
		}
	})

	t.Run("execution failure", func(t *testing.T) {
		plan := &apiPlanSpy{newSession: func(context.Context, apiSessionOptions) (api.Session, error) {
			return &apiSessionSpy{run: func(context.Context) (*api.Content, error) {
				return &api.Content{Metadata: api.Metadata{ContentType: "text/plain"}, Data: []byte("partial")},
					errors.Join(errors.New("runtime execution secret"), values)
			}}, nil
		}}
		runtime := &apiRuntimeSpy{compile: func(context.Context, api.Source, bool) (api.Plan, error) {
			return plan, nil
		}}
		env := newIntegrationEnv(t, runtime)

		compiled, err := env.client.Compile(context.Background(), api.Source{Name: "query.fql", Content: "RETURN"})
		if err != nil {
			t.Fatal(err)
		}

		session, err := compiled.NewSession(testContext(t))
		if err != nil {
			t.Fatal(err)
		}

		output, err := testoutput.Collect(session.Run(testContext(t)))

		var terminalFailure *failure.Failure
		if !errors.As(err, &terminalFailure) || terminalFailure.Category != failure.CategoryExecution {
			t.Fatalf("unexpected execution failure: %v", err)
		}

		if terminalFailure.Message != "runtime operation failed" || strings.Contains(terminalFailure.Message, "secret") ||
			!reflect.DeepEqual(terminalFailure.Diagnostics, values) {
			t.Fatalf("portable execution diagnostics changed: %#v", terminalFailure)
		}

		if output.Metadata.ContentType != "text/plain" || string(output.Data) != "partial" {
			t.Fatalf("partial encoded output changed: %#v", output)
		}
	})
}

func testDiagnostics() diagnostics.Diagnostics {
	return diagnostics.Diagnostics{{
		Kind:    diagnostics.TypeError,
		Message: "expected an expression",
		Source:  source.New("query.fql", "RETURN"),
		Annotations: []diagnostics.Annotation{{
			Range: source.Range{
				Location: source.Location{Position: source.Position{Line: 1, Column: 6}, SourceName: "query.fql"},
				Span:     source.Span{Start: 6, End: 6},
			},
			Message: "expression is missing",
			Primary: true,
		}},
		Hint: "provide a value",
		Note: "RETURN requires an expression",
	}}
}

func TestMessageLimitsRemainAtTheGRPCBoundary(t *testing.T) {
	plan := &apiPlanSpy{newSession: func(context.Context, apiSessionOptions) (api.Session, error) {
		return &apiSessionSpy{run: func(context.Context) (*api.Content, error) {
			return &api.Content{Metadata: api.Metadata{ContentType: "application/json"}, Data: []byte(strings.Repeat("x", 2048))}, nil
		}}, nil
	}}
	runtime := &apiRuntimeSpy{compile: func(context.Context, api.Source, bool) (api.Plan, error) {
		return plan, nil
	}}
	limits := server.DefaultLimits()
	limits.MaxOutboundMessageBytes = 1024
	env := newIntegrationEnv(t, runtime, server.WithLimits(limits))

	streamCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream, err := wirev1.NewRuntimeServiceClient(env.conn).Connect(streamCtx, &wirev1.ConnectRequest{ProtocolVersion: "v2", OutputFramingVersion: 1})
	if err != nil {
		t.Fatal(err)
	}

	handshake, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}

	_, err = wirev1.NewPlanServiceClient(env.conn).Compile(context.Background(), &wirev1.CompileRequest{
		ConnectionId: handshake.GetConnectionId(),
		Source:       &wirev1.Source{Content: "RETURN 1 //" + string(make([]byte, 4<<20))},
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("unexpected inbound message result: %v", err)
	}

	compiled, err := env.client.Compile(context.Background(), api.Source{Content: "large"})
	if err != nil {
		t.Fatal(err)
	}

	session, err := compiled.NewSession(testContext(t))
	if err != nil {
		t.Fatal(err)
	}

	content, err := testoutput.Collect(session.Run(testContext(t)))
	if err != nil || content == nil || len(content.Data) != 2048 {
		t.Fatalf("chunked outbound result=%v %v", content, err)
	}
}

func newIntegrationEnv(t testing.TB, runtime api.Runtime, options ...server.Option) *integrationEnv {
	t.Helper()

	return newIntegrationEnvWithDialOptions(t, runtime, nil, options...)
}

func newIntegrationEnvWithDialOptions(t testing.TB, runtime api.Runtime, dialOptions []grpc.DialOption, options ...server.Option) *integrationEnv {
	t.Helper()

	server, err := server.New(runtime, options...)
	if err != nil {
		t.Fatal(err)
	}

	listener := bufconn.Listen(8 << 20)
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(context.Background(), listener) }()

	dialOptions = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	}, dialOptions...)

	conn, err := grpc.NewClient("passthrough:///ferret-wire-test", dialOptions...)
	if err != nil {
		t.Fatal(err)
	}

	wireClient, err := client.From(testContext(t), conn)
	if err != nil {
		t.Fatal(err)
	}

	env := &integrationEnv{server: server, listener: listener, conn: conn, client: wireClient, serveErr: serveErr}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := wireClient.Close(); err != nil && !errors.Is(err, client.ErrClosed) && !env.shutdown {
			t.Errorf("client cleanup failed: %v", err)
		}

		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("server cleanup failed: %v", err)
		}

		if !env.transportClosed {
			if err := conn.Close(); err != nil {
				t.Errorf("transport cleanup failed: %v", err)
			}
		}

		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("Serve returned an error: %v", err)
			}
		case <-ctx.Done():
			t.Errorf("Serve did not settle: %v", ctx.Err())
		}
	})

	return env
}

func assertTransportNeutralParams(t *testing.T, values map[string]any) {
	t.Helper()

	input, ok := values["input"].(map[string]any)
	if !ok {
		t.Fatalf("unexpected parameter map: %#v", values)
	}

	checks := map[string]any{
		"none": nil, "boolean": true, "integer": int64(7), "float": 3.5,
		"string": "wire", "binary": []byte{1, 2}, "array": []any{"one", int64(2)},
	}
	for name, want := range checks {
		if !reflect.DeepEqual(input[name], want) {
			t.Fatalf("unexpected %s parameter: %#v", name, input[name])
		}
	}
}

func testContext(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	return ctx
}
