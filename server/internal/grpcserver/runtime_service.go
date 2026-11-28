package grpcserver

import (
	"context"
	"errors"

	"github.com/MontFerret/api"
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
	"github.com/MontFerret/wire/internal/outputstream"
	"github.com/MontFerret/wire/internal/protocol"
	wireexecution "github.com/MontFerret/wire/pkg/execution"
	"github.com/MontFerret/wire/server/internal/core"
	"github.com/MontFerret/wire/server/internal/panicboundary"
)

// RuntimeService adapts the runtime RPC contract to its core owners.
type RuntimeService struct {
	wirev1.UnimplementedRuntimeServiceServer
	info        Handshake
	runtime     api.Runtime
	connections *core.ConnectionRegistry
}

var _ wirev1.RuntimeServiceServer = (*RuntimeService)(nil)

// Connect keeps a logical connection alive for the stream and reclaims it when the stream ends.
func (s *RuntimeService) Connect(request *wirev1.ConnectRequest, stream wirev1.RuntimeService_ConnectServer) error {
	if request.GetProtocolVersion() != protocol.Version {
		return rpcError(&core.DomainError{Kind: core.ErrorKindUnsupported, Message: "unsupported Wire protocol revision"})
	}

	if request.GetOutputFramingVersion() != outputstream.Version {
		return rpcError(&core.DomainError{Kind: core.ErrorKindUnsupported, Message: "unsupported output framing version"})
	}

	connection, err := s.connections.Open()
	if err != nil {
		return rpcError(err)
	}

	defer func() {
		_ = s.connections.CloseConnection(context.Background(), connection.ID())
	}()

	ctx, cancel := core.OperationContext(stream.Context(), connection.Context())
	defer cancel()

	if err := ctx.Err(); err != nil {
		return rpcError(err)
	}

	version, err := panicboundary.Call(func() (api.Version, error) {
		return s.runtime.Version(ctx)
	})
	if err != nil {
		return rpcError(errors.Join(ctx.Err(), err))
	}

	if err := ctx.Err(); err != nil {
		return rpcError(err)
	}

	response := &wirev1.ConnectResponse{
		ConnectionId:         &wirev1.ConnectionId{Value: string(connection.ID())},
		Protocol:             protocolInfo(),
		RuntimeIdentity:      runtimeIdentity(s.info),
		RuntimeVersion:       []byte(version),
		OutputFramingVersion: outputstream.Version,
	}

	if err := stream.Send(response); err != nil {
		return err
	}

	select {
	case <-stream.Context().Done():
		return nil
	case <-connection.Context().Done():
		return nil
	}
}

// CloseConnection tears down the logical connection identified by the request.
func (s *RuntimeService) CloseConnection(ctx context.Context, request *wirev1.CloseConnectionRequest) (*wirev1.CloseConnectionResponse, error) {
	err := s.connections.CloseConnection(ctx, core.ConnectionID(request.GetConnectionId().GetValue()))
	if err != nil {
		return nil, rpcError(err)
	}

	return &wirev1.CloseConnectionResponse{}, nil
}

// Run decodes session options and registers a direct hosted-runtime execution.
func (s *RuntimeService) Run(
	ctx context.Context,
	request *wirev1.RunRequest,
) (*wirev1.RunResponse, error) {
	operation, resources, cancel, err := prepareOperation(ctx, s.connections, request.GetConnectionId())
	if err != nil {
		return nil, err
	}

	defer cancel()

	options, err := decodeSessionOptions(request.GetParameters(), request.GetOutputContentType(), request.GetOutputContentTypeSet(), request.FsRoot)
	if err != nil {
		return nil, rpcError(err)
	}

	if request.GetSource() == nil {
		return nil, rpcError(&core.DomainError{Kind: core.ErrorKindInvalidRequest, Message: "source is required"})
	}

	created, err := core.Run(operation, s.runtime, resources, decodeSource(request.GetSource()), options...)
	if err != nil {
		return nil, rpcError(err)
	}

	converted, err := execution(created.ID(), wireexecution.Snapshot{State: wireexecution.StateRunning})
	if err != nil {
		return nil, rpcError(err)
	}

	return &wirev1.RunResponse{Execution: converted}, nil
}
