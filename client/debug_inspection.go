package client

import (
	"context"
	"errors"
	"math"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	"github.com/MontFerret/api/debugger"
	"github.com/MontFerret/api/source"
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
)

// SetBreakpointAt adds one runtime breakpoint using the requested canonical
// Unified API binding mode.
func (d *debugSessionHandle) SetBreakpointAt(
	ctx context.Context,
	location source.Location,
	options debugger.BreakpointOptions,
) (debugger.Breakpoint, error) {
	return d.setBreakpoint(ctx, location, &options)
}

func (d *debugSessionHandle) setBreakpoint(ctx context.Context, location source.Location, options *debugger.BreakpointOptions) (debugger.Breakpoint, error) {
	if err := d.checkOpen(); err != nil {
		return debugger.Breakpoint{}, err
	}

	if location.Line <= 0 || location.Column < 0 {
		return debugger.Breakpoint{}, errors.New("breakpoint has an invalid line or column")
	}

	var configured *wirev1.BreakpointOptions

	if options != nil {
		bindingMode, err := breakpointBindingModeToProto(options.BindingMode)
		if err != nil {
			return debugger.Breakpoint{}, err
		}

		configured = &wirev1.BreakpointOptions{BindingMode: bindingMode}
	}

	response, err := d.client.debugClient.SetBreakpoint(ctx, &wirev1.SetBreakpointRequest{
		ConnectionId:   d.client.connectionProto(),
		DebugSessionId: &wirev1.DebugSessionId{Value: d.id},
		Location: &wirev1.Location{
			SourceName: location.SourceName,
			Position: &wirev1.Position{
				Line: int64(location.Line), Column: int64(location.Column),
			},
		},
		Options: configured,
	})
	if err != nil {
		return debugger.Breakpoint{}, decodeError(err)
	}

	if response.GetBreakpoint() == nil {
		return debugger.Breakpoint{}, invalidDebuggerResponse("breakpoint is missing")
	}

	return convertBreakpoint(response.GetBreakpoint())
}

func breakpointBindingModeToProto(value debugger.BreakpointBindingMode) (wirev1.BreakpointBindingMode, error) {
	switch value {
	case debugger.BreakpointBindNextExecutableInSource:
		return wirev1.BreakpointBindingMode_BREAKPOINT_BINDING_MODE_NEXT_EXECUTABLE_IN_SOURCE, nil
	case debugger.BreakpointBindExact:
		return wirev1.BreakpointBindingMode_BREAKPOINT_BINDING_MODE_EXACT, nil
	case debugger.BreakpointBindNextExecutableInFunction:
		return wirev1.BreakpointBindingMode_BREAKPOINT_BINDING_MODE_NEXT_EXECUTABLE_IN_FUNCTION, nil
	default:
		return 0, errors.New("invalid breakpoint binding mode")
	}
}

// DeleteBreakpoint removes one server-issued breakpoint from a created or
// stopped session.
func (d *debugSessionHandle) DeleteBreakpoint(ctx context.Context, breakpointID debugger.BreakpointID) error {
	if err := d.checkOpen(); err != nil {
		return err
	}

	if breakpointID <= 0 {
		return errors.New("breakpoint ID must be positive")
	}

	_, err := d.client.debugClient.DeleteBreakpoint(ctx, &wirev1.DeleteBreakpointRequest{
		ConnectionId:   d.client.connectionProto(),
		DebugSessionId: &wirev1.DebugSessionId{Value: d.id},
		BreakpointId:   uint64(breakpointID),
	})

	return decodeError(err)
}

// Frames returns the current paused frame followed by its callers. The slice
// index is the frame index accepted by FrameLocals and EvaluateFrame.
func (d *debugSessionHandle) Frames(ctx context.Context) ([]debugger.Frame, error) {
	if err := d.checkOpen(); err != nil {
		return nil, err
	}

	response, err := d.client.debugClient.Frames(ctx, &wirev1.FramesRequest{
		ConnectionId: d.client.connectionProto(), DebugSessionId: &wirev1.DebugSessionId{Value: d.id},
	})
	if err != nil {
		return nil, decodeError(err)
	}

	result := make([]debugger.Frame, len(response.GetFrames()))
	for i, value := range response.GetFrames() {
		converted, err := convertFrame(value, i)
		if err != nil {
			return nil, err
		}

		result[i] = converted
	}

	return result, nil
}

// FrameLocals returns runtime variables for a paused frame. Parameters are
// identified by debugger.Variable.Param.
func (d *debugSessionHandle) FrameLocals(ctx context.Context, frameIndex int) ([]debugger.Variable, error) {
	if err := d.checkOpen(); err != nil {
		return nil, err
	}

	if frameIndex < 0 || frameIndex > math.MaxInt32 {
		return nil, errors.New("frame index is out of range")
	}

	response, err := d.client.debugClient.FrameLocals(ctx, &wirev1.FrameLocalsRequest{
		ConnectionId: d.client.connectionProto(), DebugSessionId: &wirev1.DebugSessionId{Value: d.id}, FrameIndex: int32(frameIndex),
	})
	if err != nil {
		return nil, decodeError(err)
	}

	result := make([]debugger.Variable, len(response.GetVariables()))
	for i, value := range response.GetVariables() {
		converted, err := convertVariable(value)
		if err != nil {
			return nil, err
		}

		result[i] = converted
	}

	return result, nil
}

// Variables requests one bounded page in the current stop. A short page ends the selected view.
func (d *debugSessionHandle) Variables(ctx context.Context, reference debugger.ValueReference, page debugger.VariablePage) ([]debugger.Variable, error) {
	if err := d.checkOpen(); err != nil {
		return nil, err
	}

	if err := runtimeContextError(ctx); err != nil {
		return nil, err
	}

	page, err := page.Normalize()
	if err != nil {
		return nil, err
	}

	if !reference.Valid() {
		return nil, debugger.ErrInvalidValueReference
	}

	response, err := d.client.debugClient.Variables(ctx, &wirev1.VariablesRequest{
		ConnectionId: d.client.connectionProto(), DebugSessionId: &wirev1.DebugSessionId{Value: d.id}, Reference: uint64(reference),
		Page: &wirev1.VariablePage{Filter: string(page.Filter), Start: page.Start, Count: page.Count},
	})
	if err != nil {
		return nil, decodeError(err)
	}

	if response == nil || int64(len(response.GetVariables())) > page.Count {
		return nil, invalidDebuggerResponse("invalid variable page length")
	}

	result := make([]debugger.Variable, len(response.GetVariables()))
	for i, value := range response.GetVariables() {
		converted, err := convertVariable(value)
		if err != nil {
			return nil, err
		}

		result[i] = converted
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return result, nil
}

// EvaluateFrame evaluates an FQL expression in one paused frame.
func (d *debugSessionHandle) EvaluateFrame(ctx context.Context, frameIndex int, expression string) (debugger.Value, error) {
	if err := d.checkOpen(); err != nil {
		return debugger.Value{}, err
	}

	if frameIndex < 0 || frameIndex > math.MaxInt32 {
		return debugger.Value{}, errors.New("frame index is out of range")
	}

	response, err := d.client.debugClient.EvaluateFrame(ctx, &wirev1.EvaluateFrameRequest{
		ConnectionId: d.client.connectionProto(), DebugSessionId: &wirev1.DebugSessionId{Value: d.id},
		FrameIndex: int32(frameIndex), Expression: expression,
	})
	if err != nil {
		return debugger.Value{}, decodeError(err)
	}

	if response.GetValue() == nil {
		return debugger.Value{}, invalidDebuggerResponse("debug value is missing")
	}

	return convertDebugValue(response.GetValue())
}

func convertBreakpoint(value *wirev1.Breakpoint) (debugger.Breakpoint, error) {
	id, err := debuggerIDFromProto[debugger.BreakpointID](value.GetId(), "breakpoint ID", false)
	if err != nil {
		return debugger.Breakpoint{}, err
	}

	requested, err := convertSourceLocation(value.GetRequestedLocation())
	if err != nil {
		return debugger.Breakpoint{}, err
	}

	if requested == nil {
		return debugger.Breakpoint{}, invalidDebuggerResponse("requested breakpoint location is missing")
	}

	resolved, err := convertSourceRange(value.GetLocation())
	if err != nil {
		return debugger.Breakpoint{}, err
	}

	if value.GetBound() && resolved == nil {
		return debugger.Breakpoint{}, invalidDebuggerResponse("bound breakpoint has no resolved location")
	}

	pointID, err := debuggerIDFromProto[debugger.PointID](value.GetPointId(), "breakpoint point ID", true)
	if err != nil {
		return debugger.Breakpoint{}, err
	}

	functionID, err := convertFunctionID(value.GetFunctionId(), value.SignedFunctionId)
	if err != nil {
		return debugger.Breakpoint{}, err
	}

	bindingMode, err := convertBreakpointBindingMode(value.GetBindingMode())
	if err != nil {
		return debugger.Breakpoint{}, err
	}

	var location source.Range

	if resolved != nil {
		location = *resolved
	}

	return debugger.Breakpoint{
		Location:          location,
		RequestedLocation: *requested,
		ID:                id,
		PointID:           pointID,
		FunctionID:        functionID,
		BindingMode:       bindingMode,
		Bound:             value.GetBound(),
	}, nil
}

func convertFrame(value *wirev1.Frame, index int) (debugger.Frame, error) {
	if value == nil {
		return debugger.Frame{}, invalidDebuggerResponse("frame %d is missing", index)
	}

	location, err := convertSourceLocation(value.GetLocation())
	if err != nil {
		return debugger.Frame{}, err
	}

	functionID, err := convertFunctionID(value.GetFunctionId(), value.SignedFunctionId)
	if err != nil {
		return debugger.Frame{}, err
	}

	result := debugger.Frame{Name: value.GetName(), FunctionID: functionID}

	if location != nil {
		result.Location = *location
	}

	return result, nil
}

func convertBreakpointBindingMode(value wirev1.BreakpointBindingMode) (debugger.BreakpointBindingMode, error) {
	switch value {
	case wirev1.BreakpointBindingMode_BREAKPOINT_BINDING_MODE_NEXT_EXECUTABLE_IN_SOURCE:
		return debugger.BreakpointBindNextExecutableInSource, nil
	case wirev1.BreakpointBindingMode_BREAKPOINT_BINDING_MODE_EXACT:
		return debugger.BreakpointBindExact, nil
	case wirev1.BreakpointBindingMode_BREAKPOINT_BINDING_MODE_NEXT_EXECUTABLE_IN_FUNCTION:
		return debugger.BreakpointBindNextExecutableInFunction, nil
	default:
		return 0, invalidDebuggerResponse("unknown breakpoint binding mode %d", value)
	}
}

func convertDebugValue(value *wirev1.DebugValue) (debugger.Value, error) {
	if value == nil {
		return debugger.Value{}, invalidDebuggerResponse("debug value is missing")
	}

	reference, err := debuggerIDFromProto[debugger.ValueReference](value.GetReference(), "debug value reference", true)
	if err != nil {
		return debugger.Value{}, err
	}

	if !utf8.ValidString(value.GetType()) || !utf8.ValidString(value.GetDisplay()) {
		return debugger.Value{}, invalidDebuggerResponse("invalid UTF-8 in debug value")
	}

	if value.GetIndexedCount() < 0 || value.GetNamedCount() < 0 {
		return debugger.Value{}, invalidDebuggerResponse("negative child count")
	}

	result := debugger.Value{Type: value.GetType(), Display: value.GetDisplay(), Reference: reference}
	if value.IndexedCount != nil {
		result.IndexedCount = proto.Int64(value.GetIndexedCount())
	}

	if value.NamedCount != nil {
		result.NamedCount = proto.Int64(value.GetNamedCount())
	}

	return result, nil
}

func convertVariable(value *wirev1.Variable) (debugger.Variable, error) {
	if value == nil {
		return debugger.Variable{}, invalidDebuggerResponse("variable is missing")
	}

	if !utf8.ValidString(value.GetName()) {
		return debugger.Variable{}, invalidDebuggerResponse("invalid UTF-8 in variable name")
	}

	converted, err := convertDebugValue(value.GetValue())
	if err != nil {
		return debugger.Variable{}, err
	}

	return debugger.Variable{
		Name:    value.GetName(),
		Value:   converted,
		Mutable: value.GetMutable(),
		Param:   value.GetParameter(),
	}, nil
}

func convertFunctionID(legacy uint64, value *int64) (debugger.FunctionID, error) {
	if value == nil {
		return debuggerIDFromProto[debugger.FunctionID](legacy, "function ID", true)
	}

	if *value == int64(debugger.NoFunction) {
		return debugger.NoFunction, nil
	}

	result, err := debuggerIntFromProto(*value, "function ID", true)

	return debugger.FunctionID(result), err
}

func (d *debugSessionHandle) breakpoints(ctx context.Context) ([]debugger.Breakpoint, error) {
	response, err := d.client.debugClient.Breakpoints(ctx, &wirev1.BreakpointsRequest{ConnectionId: d.client.connectionProto(), DebugSessionId: &wirev1.DebugSessionId{Value: d.id}})
	if err != nil {
		return nil, decodeError(err)
	}

	return convertBreakpoints(response.GetBreakpoints())
}

func (d *debugSessionHandle) replaceBreakpoints(ctx context.Context, sourceName string, requests []debugger.BreakpointRequest) ([]debugger.Breakpoint, error) {
	converted := make([]*wirev1.BreakpointRequest, len(requests))
	for i, request := range requests {
		if request.Position.Line <= 0 || request.Position.Column < 0 {
			return nil, errors.New("invalid breakpoint position")
		}

		mode, err := breakpointBindingModeToProto(request.Options.BindingMode)
		if err != nil {
			return nil, err
		}

		converted[i] = &wirev1.BreakpointRequest{Position: &wirev1.Position{Line: int64(request.Position.Line), Column: int64(request.Position.Column)}, Options: &wirev1.BreakpointOptions{BindingMode: mode}}
	}

	response, err := d.client.debugClient.ReplaceBreakpoints(ctx, &wirev1.ReplaceBreakpointsRequest{ConnectionId: d.client.connectionProto(), DebugSessionId: &wirev1.DebugSessionId{Value: d.id}, SourceName: sourceName, Requests: converted})
	if err != nil {
		return nil, decodeError(err)
	}

	return convertBreakpoints(response.GetBreakpoints())
}

func convertBreakpoints(values []*wirev1.Breakpoint) ([]debugger.Breakpoint, error) {
	result := make([]debugger.Breakpoint, len(values))
	for i, value := range values {
		converted, err := convertBreakpoint(value)
		if err != nil {
			return nil, err
		}

		result[i] = converted
	}

	return result, nil
}

func (d *debugSessionHandle) locals(ctx context.Context) ([]debugger.Variable, error) {
	response, err := d.client.debugClient.Locals(ctx, &wirev1.LocalsRequest{ConnectionId: d.client.connectionProto(), DebugSessionId: &wirev1.DebugSessionId{Value: d.id}})
	if err != nil {
		return nil, decodeError(err)
	}

	result := make([]debugger.Variable, len(response.GetVariables()))
	for i, value := range response.GetVariables() {
		converted, err := convertVariable(value)
		if err != nil {
			return nil, err
		}

		result[i] = converted
	}

	return result, nil
}

func (d *debugSessionHandle) evaluate(ctx context.Context, expression string) (debugger.Value, error) {
	response, err := d.client.debugClient.Evaluate(ctx, &wirev1.EvaluateRequest{ConnectionId: d.client.connectionProto(), DebugSessionId: &wirev1.DebugSessionId{Value: d.id}, Expression: expression})
	if err != nil {
		return debugger.Value{}, decodeError(err)
	}

	return convertDebugValue(response.GetValue())
}
