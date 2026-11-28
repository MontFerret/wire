package client

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/MontFerret/api"
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
	"github.com/MontFerret/wire/internal/testoutput"
)

func TestFromFailureReturnsNilRuntimeAndClosesHandshake(t *testing.T) {
	for _, test := range []struct {
		name      string
		handshake *wirev1.ConnectResponse
		err       error
	}{
		{name: "missing framing version", handshake: &wirev1.ConnectResponse{RuntimeVersion: []byte{}, ConnectionId: &wirev1.ConnectionId{Value: "connection"}, Protocol: &wirev1.ProtocolInfo{Name: "ferret.wire", Version: "v2"}}},
		{name: "unsupported framing version", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 2, RuntimeVersion: []byte{}, ConnectionId: &wirev1.ConnectionId{Value: "connection"}, Protocol: &wirev1.ProtocolInfo{Name: "ferret.wire", Version: "v2"}}},
		{name: "RPC failure", err: status.Error(codes.Unavailable, "handshake unavailable")},
		{name: "empty handshake", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 1}},
		{name: "wrong protocol name", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 1, RuntimeVersion: []byte{}, ConnectionId: &wirev1.ConnectionId{Value: "connection"}, Protocol: &wirev1.ProtocolInfo{Name: "another.wire", Version: "v2"}}},
		{name: "future revision", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 1, RuntimeVersion: []byte{}, ConnectionId: &wirev1.ConnectionId{Value: "connection"}, Protocol: &wirev1.ProtocolInfo{Name: "ferret.wire", Version: "v3"}}},
		{name: "missing ID", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 1, RuntimeVersion: []byte{}, Protocol: &wirev1.ProtocolInfo{Name: "ferret.wire", Version: "v2"}}},
		{name: "missing protocol", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 1, RuntimeVersion: []byte{}, ConnectionId: &wirev1.ConnectionId{Value: "connection"}}},
		{name: "missing name", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 1, RuntimeVersion: []byte{}, ConnectionId: &wirev1.ConnectionId{Value: "connection"}, Protocol: &wirev1.ProtocolInfo{Version: "v2"}}},
		{name: "missing protocol version", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 1, RuntimeVersion: []byte{}, ConnectionId: &wirev1.ConnectionId{Value: "connection"}, Protocol: &wirev1.ProtocolInfo{Name: "ferret.wire"}}},
		{name: "missing runtime version", handshake: &wirev1.ConnectResponse{OutputFramingVersion: 1, ConnectionId: &wirev1.ConnectionId{Value: "connection"}, Protocol: &wirev1.ProtocolInfo{Name: "ferret.wire", Version: "v2"}, RuntimeIdentity: &wirev1.RuntimeIdentity{Name: "host", Version: "host-7.1"}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ended := make(chan struct{})
			server := &clientTestServer{handshake: test.handshake, connectErr: test.err, connectDone: ended}
			connection := startClientTestServer(t, server)
			ctx := testClientContext(t)

			remote, err := From(ctx, connection)
			if err == nil || remote != nil {
				t.Fatalf("From returned %v, %v; want nil runtime and an error", remote, err)
			}

			if test.err == nil && err.Error() != "Wire server returned an invalid Connect handshake" {
				t.Fatalf("malformed handshake used a different failure path: %v", err)
			}

			if test.err != nil {
				var decoded *Error
				if !errors.As(err, &decoded) || status.Code(err) != codes.Unavailable {
					t.Fatalf("constructor lost RPC failure: %v", err)
				}
			}

			select {
			case <-ended:
			case <-ctx.Done():
				t.Fatal("failed constructor retained its Connect stream")
			}
		})
	}
}

func TestFromBorrowsTransportAndDetachesConstructionContext(t *testing.T) {
	server := &clientTestServer{outputScripts: []executionOutputScript{{frames: completedOutputFrames("text/plain", []byte("done"))}}}
	connection := startClientTestServer(t, server)
	ctx, cancel := context.WithCancel(testClientContext(t))
	defer cancel()

	remote, err := From(ctx, connection)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := remote.Close(); err != nil {
			t.Error(err)
		}
	})
	cancel()

	output, err := testoutput.Collect(remote.Run(testClientContext(t), api.NewAnonymousSource("RETURN 1")))
	if err != nil || string(output.Data) != "done" {
		t.Fatalf("construction cancellation affected runtime: %v, %v", output, err)
	}

	if err := remote.Close(); err != nil {
		t.Fatal(err)
	}

	other, err := From(testClientContext(t), connection)
	if err != nil {
		t.Fatalf("runtime Close affected borrowed transport: %v", err)
	}

	if err := other.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestLegacyServerHandshakeReclaimsAllocationAndBorrowedTransport(t *testing.T) {
	ended := make(chan struct{})
	legacy := &clientTestServer{legacy: true, connectDone: ended}
	conn := startClientTestServer(t, legacy)
	ctx := testClientContext(t)

	remote, err := From(ctx, conn)
	if err == nil || remote != nil {
		t.Fatalf("v2 client published legacy runtime: %v, %v", remote, err)
	}

	select {
	case <-ended:
	case <-ctx.Done():
		t.Fatal("legacy allocation retained its stream")
	}

	calls, _, _, _ := legacy.callSnapshot()
	if len(calls) != 1 || calls[0] != call("close-connection", "connection", "") {
		t.Fatalf("legacy rollback: %v", calls)
	}

	// The alpha.5 request and acceptance predicate still work on this borrowed channel.
	legacy.connectDone = nil
	oldCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := wirev1.NewRuntimeServiceClient(conn).Connect(oldCtx, &wirev1.ConnectRequest{OutputFramingVersion: 1})
	if err != nil {
		t.Fatal(err)
	}

	reply, err := stream.Recv()
	if err != nil || reply.GetConnectionId().GetValue() == "" || reply.GetProtocol().GetName() == "" || reply.GetProtocol().GetVersion() == "" || reply.RuntimeVersion == nil || reply.GetOutputFramingVersion() != 1 {
		t.Fatalf("legacy handshake = %v, %v", reply, err)
	}
}
