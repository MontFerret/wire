package client

import (
	"errors"
	"math"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/MontFerret/api/debugger"
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
)

func TestSignedFunctionIDOverridesLegacyRepresentation(t *testing.T) {
	for _, value := range []int64{-1, 0, 17} {
		actual, err := convertFunctionID(^uint64(0), &value)
		if err != nil || int64(actual) != value {
			t.Fatalf("signed function %d: %d %v", value, actual, err)
		}
	}

	invalid := int64(-2)
	if _, err := convertFunctionID(0, &invalid); err == nil {
		t.Fatal("invalid negative function ID accepted")
	}

	if actual, err := convertFunctionID(17, nil); err != nil || actual != 17 {
		t.Fatalf("legacy function ID: %d %v", actual, err)
	}
}

func TestDebuggerResponseValidation(t *testing.T) {
	for _, item := range []*wirev1.Variable{
		nil, {},
		{Name: "\xff", Value: &wirev1.DebugValue{}},
		{Value: &wirev1.DebugValue{Display: "\xff"}},
		{Value: &wirev1.DebugValue{Type: "\xff"}},
		{Value: &wirev1.DebugValue{Reference: uint64(math.MaxInt) + 1}},
	} {
		if _, err := convertVariable(item); err == nil {
			t.Fatalf("accepted invalid variable %+v", item)
		}
	}

	for _, code := range []codes.Code{codes.InvalidArgument, codes.NotFound, codes.Unimplemented} {
		err := decodeError(status.Error(code, "invalid variable page"))
		for _, identity := range []error{debugger.ErrInvalidVariablePage, debugger.ErrInvalidValueReference, errors.ErrUnsupported} {
			if errors.Is(err, identity) {
				t.Fatalf("bare %v acquired %v", code, identity)
			}
		}
	}
}

func TestDebugValueCountsAreDetached(t *testing.T) {
	for _, counts := range []struct{ named, indexed *int64 }{
		{}, {named: proto.Int64(0)}, {indexed: proto.Int64(math.MaxInt64)},
		{named: proto.Int64(7), indexed: proto.Int64(0)},
	} {
		wire := &wirev1.DebugValue{Reference: uint64(math.MaxInt), NamedCount: counts.named, IndexedCount: counts.indexed}

		got, err := convertDebugValue(wire)
		if err != nil || got.Reference != debugger.ValueReference(math.MaxInt) {
			t.Fatalf("value = %+v, %v", got, err)
		}

		for _, pair := range [][2]*int64{{counts.named, got.NamedCount}, {counts.indexed, got.IndexedCount}} {
			source, snapshot := pair[0], pair[1]
			if (source == nil) != (snapshot == nil) || source != nil && (source == snapshot || *source != *snapshot) {
				t.Fatal("count lost presence, value, or ownership")
			}
		}
	}
}
