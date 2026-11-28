package ferret_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/MontFerret/api"
	"github.com/MontFerret/api/debugger"
	"github.com/MontFerret/ferret/v2/pkg/engine"
	"github.com/MontFerret/ferret/v2/pkg/runtime"
	"github.com/MontFerret/wire/server"
)

type (
	inspectionRuntime struct {
		api.Runtime
		observe func([]debugger.Variable)
	}

	inspectionPlan struct {
		api.Plan
		observe func([]debugger.Variable)
	}

	inspectionSession struct {
		debugger.Session
		observe func([]debugger.Variable)
	}

	inspectionProvider struct {
		runtime.Value
		named  []string
		length int64
	}
)

// Observe the native result at its publication boundary, before Wire can reject delivery.
func (r inspectionRuntime) CompileDebug(ctx context.Context, src api.Source, options ...api.PlanOption) (api.Plan, error) {
	plan, err := r.Runtime.CompileDebug(ctx, src, options...)
	if err != nil {
		return nil, err
	}

	return inspectionPlan{plan, r.observe}, nil
}

func (p inspectionPlan) NewDebugSession(ctx context.Context, options ...api.SessionOption) (debugger.Session, error) {
	session, err := p.Plan.NewDebugSession(ctx, options...)
	if err != nil {
		return nil, err
	}

	return inspectionSession{session, p.observe}, nil
}

func (s inspectionSession) Variables(ctx context.Context, ref debugger.ValueReference, page debugger.VariablePage) ([]debugger.Variable, error) {
	children, err := s.Session.Variables(ctx, ref, page)
	if err == nil {
		s.observe(children)
	}

	return children, err
}

func (p inspectionProvider) DebugChildrenInfo() runtime.DebugChildrenInfo {
	return runtime.DebugChildrenInfo{Named: runtime.DebugChildView{Readable: true}, Indexed: runtime.DebugChildView{Readable: true}}
}

func (p inspectionProvider) DebugChildAt(ctx context.Context, kind debugger.VariableFilter, pos int64) (string, runtime.Value, bool, error) {
	if err := ctx.Err(); err != nil {
		return "", nil, false, err
	}

	if pos >= p.length {
		return "", nil, false, nil
	}

	if kind == debugger.VariableFilterNamed {
		if p.named != nil {
			return p.named[pos], runtime.Int(pos), true, nil
		}

		return fmt.Sprintf("property-%07d", pos), runtime.Int(pos), true, nil
	}

	return "", runtime.Int(pos), true, nil
}

func hostedValue(value runtime.Value) engine.Option {
	return engine.WithFunctionsRegistrar(func(ns runtime.Namespace) {
		ns.Function().A0().Add("INSPECTION_FIXTURE", func(context.Context) (runtime.Value, error) {
			return value, nil
		})
	})
}

func stopInspection(t testing.TB, h *harness, program string, line int, options ...api.SessionOption) debugger.Session {
	t.Helper()
	src := api.NewSource("inspection.fql", program)

	plan, err := h.runtime.CompileDebug(h.ctx, src, api.WithOptimizationLevel(api.OptimizationNone))
	if err != nil {
		t.Fatal(err)
	}

	h.own(plan)

	session, err := plan.NewDebugSession(h.ctx, options...)
	if err != nil {
		t.Fatal(err)
	}

	h.own(session)

	bp, err := session.SetBreakpoint(h.ctx, api.Location{SourceName: src.Name, Position: api.Position{Line: line, Column: 1}})
	if err != nil || !bp.Bound {
		t.Fatalf("breakpoint = %+v, %v", bp, err)
	}

	if _, err := session.Start(h.ctx); err != nil {
		t.Fatal(err)
	}

	stop, err := session.Continue(h.ctx)
	if err != nil || stop == nil || stop.Reason != debugger.ReasonBreakpoint || stop.Location.Line != line {
		t.Fatalf("breakpoint stop = %+v, %v", stop, err)
	}

	return session
}

func binding(t testing.TB, h *harness, session debugger.Session, name string) debugger.Value {
	t.Helper()

	locals, err := session.Locals(h.ctx)
	if err != nil {
		t.Fatal(err)
	}

	for _, local := range locals {
		if local.Name == name {
			return local.Value
		}
	}

	t.Fatalf("missing binding %q in %v", name, locals)

	return debugger.Value{}
}

func TestNativeMillionElementPage(t *testing.T) {
	limits := server.DefaultLimits()
	limits.MaxDebugSessionsPerConnection = 1
	h := configuredHarness(t, time.Minute, nil, nil, server.WithLimits(limits))
	session := stopInspection(t, h, "LET items = (FOR i IN 0..999999 RETURN i >= 999980 ? [i] : i)\nLET last = items[999999]\nRETURN last", 2)

	root := binding(t, h, session, "items")
	if root.Type != "Array" || root.Display != "Array(1000000)" || !root.Reference.Valid() || root.IndexedCount == nil || *root.IndexedCount != 1_000_000 || root.NamedCount == nil || *root.NamedCount != 0 {
		t.Fatalf("million-element root = %+v", root)
	}

	tail := debugger.VariablePage{Filter: debugger.VariableFilterIndexed, Start: 999980, Count: 20}

	children, err := session.Variables(h.ctx, root.Reference, tail)
	if err != nil || len(children) != 20 {
		t.Fatalf("tail = %v, %v", children, err)
	}

	for i, child := range children {
		if child.Name != strconv.Itoa(999980+i) || !child.Value.Reference.Valid() {
			t.Fatalf("tail[%d] = %+v", i, child)
		}
	}

	for _, skip := range []int{0, 7} {
		page := tail
		page.Start += int64(skip)

		got, err := session.Variables(h.ctx, root.Reference, page)
		if err != nil || !reflect.DeepEqual(got, children[skip:]) {
			t.Fatalf("overlap %d = %+v, %v", skip, got, err)
		}
	}

	for i, child := range children {
		nested, err := session.Variables(h.ctx, child.Value.Reference, debugger.VariablePage{})
		if err != nil || len(nested) != 1 || nested[0].Value.Display != strconv.Itoa(999980+i) {
			t.Fatalf("nested child %s = %+v, %v", child.Name, nested, err)
		}
	}

	stop, err := session.StepOver(h.ctx)
	if err != nil || stop == nil || stop.Reason != debugger.ReasonStep {
		t.Fatalf("next stop = %+v, %v", stop, err)
	}

	if page, err := session.Variables(h.ctx, root.Reference, tail); page != nil || !errors.Is(err, debugger.ErrInvalidValueReference) {
		t.Fatalf("expired root = %+v, %v", page, err)
	}

	if err := session.Close(); err != nil {
		t.Fatal(err)
	}

	// Reuse the sole session slot on the same connection before harness teardown.
	stopInspection(t, h, "LET value = 1\nRETURN value", 2)

	if err := h.closeWire(); err != nil {
		t.Fatal(err)
	}

	if *root.IndexedCount != 1_000_000 || *children[19].Value.IndexedCount != 1 || children[19].Name != "999999" {
		t.Fatal("closing the session changed an inspection snapshot")
	}
}

func TestNativeObjectPages(t *testing.T) {
	keys := []string{"", "  ", "0", "a.b", "é", "�"}
	for _, form := range []string{"small", "large", "sparse"} {
		t.Run(form, func(t *testing.T) {
			obj := runtime.NewObject()
			for i := len(keys) - 1; i >= 0; i-- {
				obj.SetString(keys[i], runtime.Int(i))
			}

			if form != "small" {
				for i := range 256 {
					obj.SetString(fmt.Sprint(i, "-extra"), runtime.True)
				}

				if form == "sparse" {
					for i := range 256 {
						if err := obj.RemoveKey(t.Context(), runtime.String(fmt.Sprint(i, "-extra"))); err != nil {
							t.Fatal(err)
						}
					}
				}
			}

			h := configuredHarness(t, testTimeout, []engine.Option{hostedValue(obj)}, nil)
			session := stopInspection(t, h, "LET item = INSPECTION_FIXTURE()\nRETURN item", 2)
			root := binding(t, h, session, "item")
			count := int64(len(keys))

			if form == "large" {
				count += 256
			}

			if root.NamedCount == nil || *root.NamedCount != count || root.IndexedCount == nil || *root.IndexedCount != 0 || root.Reference.Valid() != (form == "small") {
				t.Fatalf("object %s = %+v", form, root)
			}

			if form == "small" {
				for i, want := range keys {
					got, err := session.Variables(h.ctx, root.Reference, debugger.VariablePage{Filter: debugger.VariableFilterNamed, Start: int64(i), Count: 1})
					if err != nil || len(got) != 1 || got[0].Name != want {
						t.Fatalf("object key %d = %+v, %v", i, got, err)
					}
				}
			}
		})
	}
}

func TestNativeProviderViews(t *testing.T) {
	provider := inspectionProvider{Value: runtime.True, named: []string{"bad\xff", "�"}, length: 2}
	h := configuredHarness(t, testTimeout, []engine.Option{hostedValue(provider)}, nil)
	session := stopInspection(t, h, "LET item = INSPECTION_FIXTURE()\nRETURN item", 2)

	root := binding(t, h, session, "item")
	if root.IndexedCount != nil || root.NamedCount != nil || !root.Reference.Valid() {
		t.Fatalf("provider = %+v", root)
	}

	if page, err := session.Variables(h.ctx, root.Reference, debugger.VariablePage{}); page != nil || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("combined view = %+v, %v", page, err)
	}

	if page, err := session.Variables(h.ctx, root.Reference, debugger.VariablePage{Filter: debugger.VariableFilterNamed, Count: 1}); page != nil || err == nil {
		t.Fatalf("malformed key = %+v, %v", page, err)
	}

	for _, tc := range []struct {
		filter debugger.VariableFilter
		name   string
	}{{debugger.VariableFilterNamed, "�"}, {debugger.VariableFilterIndexed, "1"}} {
		page, err := session.Variables(h.ctx, root.Reference, debugger.VariablePage{Filter: tc.filter, Start: 1, Count: 2})
		if err != nil || len(page) != 1 || page[0].Name != tc.name {
			t.Fatalf("filtered page = %+v, %v", page, err)
		}
	}
}

func TestNativeDeliveryAfterPublication(t *testing.T) {
	published := make(chan []debugger.Variable, 1)
	observe := func(rt api.Runtime) api.Runtime {
		return inspectionRuntime{rt, func(children []debugger.Variable) { published <- children }}
	}
	limits := server.DefaultLimits()
	limits.MaxOutboundMessageBytes = 300
	h := configuredHarness(t, testTimeout, nil, observe, server.WithLimits(limits))
	session := stopInspection(t, h, "LET item = (FOR i IN 0..29 RETURN [i])\nRETURN item", 2)
	root := binding(t, h, session, "item")
	read := func(start, count int64) ([]debugger.Variable, []debugger.Variable, error) {
		got, err := session.Variables(h.ctx, root.Reference, debugger.VariablePage{Start: start, Count: count})
		select {
		case committed := <-published:
			return got, committed, err
		case <-h.ctx.Done():
			t.Fatalf("no hosted publication: %v", err)

			return nil, nil, err
		}
	}

	earlier, _, err := read(0, 1)
	if err != nil || len(earlier) != 1 {
		t.Fatalf("earlier page = %v, %v", earlier, err)
	}

	got, committed, err := read(0, 30)
	if status.Code(err) != codes.ResourceExhausted || got != nil || len(committed) != 30 {
		t.Fatalf("delivery = %v, %v, published %d", got, err, len(committed))
	}

	retry, _, err := read(15, 2)
	if err != nil || !reflect.DeepEqual(retry, committed[15:17]) || !retry[0].Value.Reference.Valid() {
		t.Fatalf("retry = %+v, %v", retry, err)
	}

	old, err := session.Variables(h.ctx, earlier[0].Value.Reference, debugger.VariablePage{})
	if err != nil || len(old) != 1 || old[0].Value.Display != "0" {
		t.Fatalf("earlier handle = %v, %v", old, err)
	}
}

func TestNativePageAtRuntimeError(t *testing.T) {
	h := newHarness(t)
	session := stopInspection(t, h, "LET box = [1]\nLET x = box[0]\nRETURN x / @zero", 2, api.WithParam("zero", 0))

	event, err := session.Continue(h.ctx)
	if err != nil || event == nil || event.Reason != debugger.ReasonRuntimeError {
		t.Fatalf("runtime error stop = %+v, %v", event, err)
	}

	root := binding(t, h, session, "box")

	page, err := session.Variables(h.ctx, root.Reference, debugger.VariablePage{})
	if err != nil || len(page) != 1 || page[0].Value.Display != "1" {
		t.Fatalf("runtime error children = %+v, %v", page, err)
	}
}
