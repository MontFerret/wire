package grpcserver

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/MontFerret/api/debugger"
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
	"github.com/MontFerret/wire/server/internal/core"
)

// Frames converts stopped-debugger frames, rejecting unrepresentable runtime values.
func (s *DebugService) Frames(ctx context.Context, request *wirev1.FramesRequest) (*wirev1.FramesResponse, error) {
	operation, resources, cancel, err := prepareOperation(ctx, s.connections, request.GetConnectionId())
	if err != nil {
		return nil, err
	}

	defer cancel()

	session, err := resources.DebugSession(operation, core.DebugSessionID(request.GetDebugSessionId().GetValue()))
	if err != nil {
		return nil, rpcError(err)
	}

	values, err := session.Frames(operation)
	if err != nil {
		return nil, rpcError(err)
	}

	result := make([]*wirev1.Frame, len(values))
	for i, value := range values {
		converted, err := frame(value)
		if err != nil {
			return nil, rpcError(err)
		}

		result[i] = converted
	}

	return &wirev1.FramesResponse{Frames: result}, nil
}

// FrameLocals converts variables from the requested stopped frame.
func (s *DebugService) FrameLocals(ctx context.Context, request *wirev1.FrameLocalsRequest) (*wirev1.FrameLocalsResponse, error) {
	operation, resources, cancel, err := prepareOperation(ctx, s.connections, request.GetConnectionId())
	if err != nil {
		return nil, err
	}

	defer cancel()

	session, err := resources.DebugSession(operation, core.DebugSessionID(request.GetDebugSessionId().GetValue()))
	if err != nil {
		return nil, rpcError(err)
	}

	values, err := session.FrameLocals(operation, int(request.GetFrameIndex()))
	if err != nil {
		return nil, rpcError(err)
	}

	result, err := variablesToProto(values)
	if err != nil {
		return nil, rpcError(err)
	}

	return &wirev1.FrameLocalsResponse{Variables: result}, nil
}

// Variables validates a protocol reference before expanding and converting its children.
func (s *DebugService) Variables(ctx context.Context, request *wirev1.VariablesRequest) (*wirev1.VariablesResponse, error) {
	operation, resources, cancel, err := prepareOperation(ctx, s.connections, request.GetConnectionId())
	if err != nil {
		return nil, err
	}

	defer cancel()

	reference, err := debuggerIDFromProto[debugger.ValueReference](request.GetReference(), "value reference")
	if err != nil {
		return nil, rpcError(&core.DomainError{Kind: core.ErrorKindInvalidReferenceEncoding, Message: "invalid value reference", Cause: debugger.ErrInvalidValueReference})
	}

	session, err := resources.DebugSession(operation, core.DebugSessionID(request.GetDebugSessionId().GetValue()))
	if err != nil {
		return nil, rpcError(err)
	}

	operation, stopDelivery := core.OperationContext(operation, session.DeliveryContext())
	defer stopDelivery()

	page := request.GetPage()

	values, err := session.Variables(operation, reference, debugger.VariablePage{
		Filter: debugger.VariableFilter(page.GetFilter()), Start: page.GetStart(), Count: page.GetCount(),
	})
	if err != nil {
		return nil, rpcError(err)
	}

	// String lengths alone give a cheap lower bound before UTF-8 scans or conversion.
	remaining := s.maxOutbound
	for _, item := range values {
		for _, field := range [...]string{item.Name, item.Value.Type, item.Value.Display} {
			if len(field) > remaining {
				return nil, outboundLimitError("variable page exceeds outbound message limit")
			}

			remaining -= len(field)
		}
	}

	result, err := variablesToProto(values)
	if err != nil {
		return nil, rpcError(err)
	}

	response := &wirev1.VariablesResponse{Variables: result}
	if proto.Size(response) > s.maxOutbound {
		return nil, outboundLimitError("variable page exceeds outbound message limit")
	}

	if err := operation.Err(); err != nil {
		return nil, rpcError(err)
	}

	return response, nil
}

// EvaluateFrame evaluates in a stopped frame and converts the resulting debugger value.
func (s *DebugService) EvaluateFrame(ctx context.Context, request *wirev1.EvaluateFrameRequest) (*wirev1.EvaluateFrameResponse, error) {
	operation, resources, cancel, err := prepareOperation(ctx, s.connections, request.GetConnectionId())
	if err != nil {
		return nil, err
	}

	defer cancel()

	session, err := resources.DebugSession(operation, core.DebugSessionID(request.GetDebugSessionId().GetValue()))
	if err != nil {
		return nil, rpcError(err)
	}

	value, err := session.EvaluateFrame(operation, int(request.GetFrameIndex()), request.GetExpression())
	if err != nil {
		return nil, rpcError(err)
	}

	converted, err := debugValue(value)
	if err != nil {
		return nil, rpcError(err)
	}

	return &wirev1.EvaluateFrameResponse{Value: converted}, nil
}
