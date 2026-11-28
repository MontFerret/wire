package ferret_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/MontFerret/api"
	"github.com/MontFerret/api/debugger"
	"github.com/MontFerret/ferret/v2/pkg/engine"
	"github.com/MontFerret/ferret/v2/pkg/runtime"
	wirev1 "github.com/MontFerret/wire/gen/ferret/wire/v1"
	"github.com/MontFerret/wire/server"
)

func BenchmarkNativeVariablePage(b *testing.B) {
	for _, kind := range []string{"scalar", "expandable", "named"} {
		for _, size := range []int{100, 10_000, 1_000_000} {
			b.Run(fmt.Sprintf("%s/%d", kind, size), func(b *testing.B) {
				var value runtime.Value
				page := debugger.VariablePage{Filter: debugger.VariableFilterIndexed, Start: int64(size - 20), Count: 20}

				if kind == "named" {
					value = inspectionProvider{Value: runtime.True, length: int64(size)}
					page.Filter = debugger.VariableFilterNamed
				} else {
					items := make([]runtime.Value, size)
					for i := range items {
						items[i] = runtime.Int(i)
					}

					if kind == "expandable" {
						for i := size - 20; i < size; i++ {
							items[i] = runtime.NewArrayOf([]runtime.Value{runtime.Int(i)})
						}
					}

					value = runtime.NewArrayOf(items)
				}

				var calls, encodedBytes atomic.Int64
				observe := func(rt api.Runtime) api.Runtime {
					return inspectionRuntime{rt, func(_ []debugger.Variable) { calls.Add(1) }}
				}
				measure := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
					reply, err := next(ctx, req)
					if res, ok := reply.(*wirev1.VariablesResponse); ok && err == nil && encodedBytes.Load() == 0 {
						encodedBytes.Store(int64(proto.Size(res)))
					}

					return reply, err
				}
				h := configuredHarness(b, 2*time.Minute, []engine.Option{hostedValue(value)}, observe, server.WithUnaryInterceptors(measure))
				session := stopInspection(b, h, "LET items = INSPECTION_FIXTURE()\nRETURN items", 2)
				root := binding(b, h, session, "items")
				// Warm the stop's handles and measure the encoded response outside the timed loop.
				if got, err := session.Variables(h.ctx, root.Reference, page); err != nil || len(got) != 20 {
					b.Fatalf("warmup = %v, %v", got, err)
				}

				calls.Store(0)
				b.ReportAllocs()
				for b.Loop() {
					got, err := session.Variables(h.ctx, root.Reference, page)
					if err != nil || len(got) != 20 {
						b.Fatalf("page = %v, %v", got, err)
					}
				}

				if calls.Load() != int64(b.N) || encodedBytes.Load() == 0 {
					b.Fatalf("calls=%d bytes=%d", calls.Load(), encodedBytes.Load())
				}

				b.ReportMetric(float64(calls.Load())/float64(b.N), "hosted-calls/op")
				b.ReportMetric(float64(encodedBytes.Load()), "proto-B/op")
			})
		}
	}
}
