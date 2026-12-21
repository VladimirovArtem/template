//go:generate go tool mockgen -destination client_mock_test.go -package push github.com/VladimirovArtem/template/internal/generated/push/v1 PushServiceClient

package push

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/VladimirovArtem/template/internal/config"
	pushv1 "github.com/VladimirovArtem/template/internal/generated/push/v1"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

const (
	decisionsMetric = "tripgo.ratelimit.decisions"
	retriesMetric   = "tripgo.retry.attempts"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func (b *bucket) allow(ctx context.Context, changed <-chan struct{}) bool {
	allowed, _ := b.acquire(ctx, changed)
	return allowed
}

func TestSharedBucket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBucket(10, 2)
		ctx := t.Context()
		interrupted := make(chan struct{})
		close(interrupted)
		if b.allow(ctx, interrupted) {
			t.Fatal("opened breaker consumed a token")
		}
		for range 2 {
			if !b.allow(ctx, nil) {
				t.Fatal("missing initial token")
			}
		}
		if b.allow(ctx, nil) {
			t.Fatal("burst")
		}
		for range 10 {
			<-time.After(50 * time.Millisecond)
			if b.allow(ctx, nil) {
				t.Fatal("half token")
			}
			<-time.After(50 * time.Millisecond)
			if !b.allow(ctx, nil) || b.allow(ctx, nil) {
				t.Fatal("one token each 100ms")
			}
		}
		<-time.After(time.Hour)
		if !b.allow(ctx, nil) {
			t.Fatal("refill")
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if b.allow(canceled, nil) {
			t.Fatal("cancelled call consumed token")
		}
		var wg sync.WaitGroup
		var n atomic.Int32
		for range 64 {
			wg.Go(func() {
				if b.allow(ctx, nil) {
					n.Add(1)
				}
			})
		}
		wg.Wait()
		if n.Load() != 1 {
			t.Fatalf("last token issued %d times", n.Load())
		}
	})
}

func protectedTestClient(t *testing.T, threshold, burst int) (*Client, *MockPushServiceClient, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = meters.Shutdown(context.Background()) })
	retries, err := retry.New(config.Retry{MaxAttempts: 3, Initial: time.Millisecond, Max: time.Second, Multiplier: 2}, slog.New(slog.DiscardHandler), meters)
	if err != nil {
		t.Fatal(err)
	}
	mock := NewMockPushServiceClient(gomock.NewController(t))
	duration, err := meters.Meter("test").Float64Histogram("rpc.client.duration")
	if err != nil {
		t.Fatal(err)
	}
	gateway := &Gateway{client: mock, timeout: time.Second, tracer: tracenoop.NewTracerProvider().Tracer("test"), duration: duration}
	client, err := Protect(gateway, config.PushLimits{RPS: 10, Burst: burst, Failures: threshold, Successes: 2, OpenTimeout: time.Second}, retries, meters, nil)
	if err != nil {
		t.Fatal(err)
	}
	return client, mock, reader
}

func TestBreakerRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, mock, reader := protectedTestClient(t, 2, 20)
		errRemote := status.Error(codes.Unavailable, "fail")
		send := func() error { return c.RequestPosition(t.Context(), testPositionRequest()) }
		call := func(err error, n int) {
			mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, err).Times(n)
		}
		call(errRemote, 2)
		if status.Code(send()) != codes.Unavailable {
			t.Fatal("failure lost")
		}
		start := time.Now()
		for range 5 {
			if !errors.Is(send(), logging.ErrPushOpen) || !errors.Is(c.CheckAvailable(), logging.ErrPushOpen) {
				t.Fatal("unprotected call")
			}
		}
		if time.Since(start) != 0 {
			t.Fatal("open state waited")
		}
		<-time.After(time.Second)
		call(errRemote, 1)
		if status.Code(send()) != codes.Unavailable || !errors.Is(send(), logging.ErrPushOpen) {
			t.Fatal("probe failure")
		}
		<-time.After(time.Second)
		call(nil, 2)
		if send() != nil || c.breaker.state != halfOpen || send() != nil || c.breaker.state != closed {
			t.Fatal("probe success")
		}
		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		transitions := map[string]int64{}
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name != "tripgo.circuit_breaker.transitions" {
					continue
				}
				for _, pt := range m.Data.(metricdata.Sum[int64]).DataPoints {
					a, _ := pt.Attributes.Value(attribute.Key("from"))
					b, _ := pt.Attributes.Value(attribute.Key("to"))
					transitions[a.AsString()+"/"+b.AsString()] = pt.Value
				}
			}
		}
		if transitions["closed/open"] != 1 || transitions["open/half-open"] != 2 || transitions["half-open/open"] != 1 || transitions["half-open/closed"] != 1 {
			t.Fatalf("transitions=%v", transitions)
		}
	})
}

func TestConcurrentProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, _ := protectedTestClient(t, 1, 1)
		b, ctx := &c.breaker, t.Context()
		stale, _ := b.admit(ctx)
		b.finish(ctx, stale, failed)
		<-time.After(time.Second)
		var wg sync.WaitGroup
		var successes atomic.Int32
		for range 64 {
			wg.Go(func() {
				if _, ok := b.admit(ctx); ok {
					successes.Add(1)
				}
			})
		}
		wg.Wait()
		b.finish(ctx, stale, succeeded)
		if successes.Load() != 1 || !b.probing || b.successes != 0 {
			t.Fatal("stale result or concurrent probes")
		}
		b.finish(ctx, b.generation, ignored)
		if !c.bucket.allow(ctx, nil) {
			t.Fatal("token missing")
		}
		short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
		defer stop()
		if !errors.Is(c.RequestPosition(short, testPositionRequest()), logging.ErrPushLimited) || c.CheckAvailable() != nil {
			t.Fatal("token denial held the probe")
		}
		<-time.After(time.Second)
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		if !errors.Is(c.try(cancelCtx, testPositionRequest(), &retry.Attempt{}), context.Canceled) || c.CheckAvailable() != nil {
			t.Fatal("cancelled probe stuck")
		}
	})
}

func TestProbePanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, mock, _ := protectedTestClient(t, 1, 4)
		c.breaker.finish(t.Context(), c.breaker.generation, failed)
		<-time.After(time.Second)
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil)
		if err := c.RequestPosition(t.Context(), testPositionRequest()); err != nil || c.breaker.successes != 1 {
			t.Fatalf("first probe failed: %v", err)
		}
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Do(func(context.Context, *pushv1.SendPushRequest, ...grpc.CallOption) { panic("panic") })
		func() {
			defer func() {
				if recover() == nil {
					t.Error("expected panic to reach the worker")
				}
			}()
			_ = c.RequestPosition(t.Context(), testPositionRequest())
		}()
		if !errors.Is(c.CheckAvailable(), logging.ErrPushOpen) || c.breaker.state != open || c.breaker.successes != 0 {
			t.Fatal("panic did not reopen breaker and reset consecutive successes")
		}
		<-time.After(time.Second)
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).Times(2)
		send := func() error { return c.RequestPosition(t.Context(), testPositionRequest()) }
		if send() != nil || c.breaker.state != halfOpen || send() != nil || c.breaker.state != closed {
			t.Fatal("expected two new successful probes after panic")
		}
	})
}

func TestRetriesShareDeadlineAndTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, mock, reader := protectedTestClient(t, 5, 2)
		c.gateway.timeout = 50 * time.Millisecond
		request := testPositionRequest()
		start := time.Now()
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, in *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
				deadline, _ := ctx.Deadline()
				if in.GetRequestId() != request.RequestID.String() || deadline.Sub(start) != c.gateway.timeout {
					t.Fatal("retry changed request identity or deadline")
				}
				return nil, status.Error(codes.Unavailable, "retry")
			}).Times(2)
		if err := c.RequestPosition(t.Context(), request); !errors.Is(err, logging.ErrPushLimited) {
			t.Fatalf("rate limit error = %v", err)
		}
		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		var calls uint64
		var retries int64
		values := map[string]int64{}
		for _, scope := range data.ScopeMetrics {
			for _, metric := range scope.Metrics {
				switch metric.Name {
				case "rpc.client.duration":
					for _, pt := range metric.Data.(metricdata.Histogram[float64]).DataPoints {
						calls += pt.Count
					}
				case decisionsMetric:
					for _, pt := range metric.Data.(metricdata.Sum[int64]).DataPoints {
						v, _ := pt.Attributes.Value("result")
						values[v.AsString()] += pt.Value
					}
				case retriesMetric:
					for _, pt := range metric.Data.(metricdata.Sum[int64]).DataPoints {
						if v, _ := pt.Attributes.Value("outcome"); v.AsString() == retry.Again {
							retries += pt.Value
						}
					}
				}
			}
		}
		if calls != 2 || retries != 1 || values["allowed"] != 2 || values["throttled"] != 1 {
			t.Fatalf("calls=%d, retries=%d, decisions=%v", calls, retries, values)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		c, mock, _ := protectedTestClient(t, 1, 3)
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
				<-ctx.Done()
				return nil, status.Error(codes.DeadlineExceeded, "timeout")
			})
		if err := c.RequestPosition(t.Context(), testPositionRequest()); !errors.Is(err, context.DeadlineExceeded) || c.CheckAvailable() == nil {
			t.Fatal("deadline did not trip breaker")
		}
	})
}

func TestGRPCRetryAfter(t *testing.T) {
	var calls atomic.Int32
	req := testPositionRequest()
	addr := startPushTestServer(t, &testPushServer{send: func(ctx context.Context, in *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		if in.GetRequestId() != req.RequestID.String() {
			t.Error("request id changed")
		}
		if calls.Add(1) == 1 {
			if err := grpc.SetTrailer(ctx, metadata.Pairs("retry-after", "0")); err != nil {
				t.Error(err)
			}
			return nil, status.Error(codes.ResourceExhausted, "throttle")
		}
		return &pushv1.SendPushResponse{}, nil
	}})
	gateway, reader := newTestGateway(t, addr, gatewayTestBudget)
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = traces.Shutdown(context.Background()) })
	gateway.tracer = traces.Tracer("push")
	ctx, parent := traces.Tracer("positions").Start(t.Context(), "positions.request")
	defer parent.End()
	client, _, _ := protectedTestClient(t, 5, 10)
	client.gateway = gateway
	var err error
	client.retries, err = retry.New(config.Retry{MaxAttempts: 2, Initial: time.Hour, Max: time.Hour, Multiplier: 2}, slog.New(slog.DiscardHandler), sdkmetric.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RequestPosition(ctx, req); err != nil || calls.Load() != 2 {
		t.Fatalf("retry-after: calls=%d err=%v", calls.Load(), err)
	}
	assertRPCDurations(t, reader, codes.ResourceExhausted, codes.OK)
	spans := recorder.Ended()
	if len(spans) != 2 || spans[0].SpanContext().SpanID() == spans[1].SpanContext().SpanID() {
		t.Fatal("expected a separate span per attempt")
	}
	for _, span := range spans {
		if span.Parent().SpanID() != parent.SpanContext().SpanID() || span.SpanContext().TraceID() != parent.SpanContext().TraceID() {
			t.Fatal("push attempts must have the same worker parent")
		}
	}
}

func TestBucketWaitWithinDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBucket(10, 1)
		ctx, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		start := time.Now()
		if !b.allow(ctx, nil) {
			t.Fatal("missing initial token")
		}
		if !b.allow(ctx, nil) || time.Since(start) != 100*time.Millisecond {
			t.Fatal("did not wait for refill")
		}
		canceled, cancel := context.WithCancel(ctx)
		result := make(chan bool, 1)
		go func() { result <- b.allow(canceled, nil) }()
		synctest.Wait()
		cancel()
		if <-result || time.Since(start) != 100*time.Millisecond {
			t.Fatal("cancellation did not interrupt wait")
		}
		short, closeCtx := context.WithTimeout(ctx, 50*time.Millisecond)
		defer closeCtx()
		if b.allow(short, nil) || time.Since(start) != 100*time.Millisecond {
			t.Fatal("wait exceeded budget")
		}
		if !b.allow(ctx, nil) || time.Since(start) != 200*time.Millisecond {
			t.Fatal("cancelled attempt consumed capacity")
		}
	})
}

func TestTripCompletedDuringTokenWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, reader := protectedTestClient(t, 1, 1)
		if !c.bucket.allow(t.Context(), nil) {
			t.Fatal("missing initial token")
		}
		request := testPositionRequest()
		request.ReferenceAt = time.Now()
		c.stillStale = func(_ context.Context, trip model.StaleTrip) (bool, error) {
			if trip.ID != request.TripID || trip.DriverID != request.DriverID || trip.ReferenceAt != request.ReferenceAt {
				t.Fatal("candidate identity lost")
			}
			return time.Since(request.ReferenceAt) < 100*time.Millisecond, nil
		}
		err := c.RequestPosition(t.Context(), request)
		if !errors.Is(err, model.ErrPositionRequestObsolete) || c.CheckAvailable() != nil {
			t.Fatalf("expected obsolete request and healthy breaker, got %v", err)
		}
		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == retriesMetric || m.Name == decisionsMetric {
					t.Errorf("counted an obsolete request in %s", m.Name)
				}
			}
		}
	})
}

func TestBreakerOpensDuringTokenWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, _ := protectedTestClient(t, 1, 1)
		if !c.bucket.allow(t.Context(), nil) {
			t.Fatal("missing initial token")
		}
		start := time.Now()
		waiting := make(chan error, 1)
		go func() { waiting <- c.RequestPosition(t.Context(), testPositionRequest()) }()
		synctest.Wait()
		g, ok := c.breaker.admit(t.Context())
		if !ok {
			t.Fatal("expected closed breaker")
		}
		c.breaker.finish(t.Context(), g, failed)
		if !errors.Is(<-waiting, logging.ErrPushOpen) || time.Since(start) != 0 {
			t.Fatal("open circuit let through a waiting request")
		}
	})
}

func TestBreakerOpensDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, mock, _ := protectedTestClient(t, 2, 3)
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, status.Error(codes.Unavailable, "offline")).Times(2)
		start := time.Now()
		waiting := make(chan error, 1)
		go func() { waiting <- c.RequestPosition(t.Context(), testPositionRequest()) }()
		synctest.Wait()
		if err := c.RequestPosition(t.Context(), testPositionRequest()); status.Code(err) != codes.Unavailable {
			t.Fatalf("second call: %v", err)
		}
		if err := <-waiting; !errors.Is(err, logging.ErrPushOpen) || time.Since(start) != 0 {
			t.Fatalf("backoff was not interrupted immediately: elapsed=%v err=%v", time.Since(start), err)
		}
	})
}

func TestDeadlineInTokenQueueCountsAsThrottled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, reader := protectedTestClient(t, 2, 1)
		c.bucket.turn <- struct{}{}
		defer func() { <-c.bucket.turn }()
		err := c.RequestPosition(t.Context(), testPositionRequest())
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline in token queue, got %v", err)
		}
		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		var throttled bool
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == retriesMetric {
					t.Fatal("local timeout counted as a remote attempt")
				}
				if m.Name != decisionsMetric {
					continue
				}
				points := m.Data.(metricdata.Sum[int64]).DataPoints
				if len(points) != 1 || points[0].Value != 1 {
					t.Fatalf("unexpected decisions: %v", points)
				}
				v, _ := points[0].Attributes.Value("result")
				throttled = v.AsString() == "throttled"
			}
		}
		if !throttled {
			t.Fatal("missing throttled decision")
		}
	})
}

func TestBucketSharesRefillsAcrossWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBucket(20, 40)
		start := time.Now()
		var workers sync.WaitGroup
		for range 4 {
			workers.Go(func() {
				for range 25 {
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					allowed := b.allow(ctx, nil)
					cancel()
					if !allowed {
						t.Error("one worker missed its turn")
						return
					}
				}
			})
		}
		workers.Wait()
		if d := time.Since(start); d != 3*time.Second {
			t.Fatalf("100 attempts, 40 initial, 20/s: %v", d)
		}
	})
}

func TestPermanentPushError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, mock, _ := protectedTestClient(t, 1, 1)
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.InvalidArgument, "invalid request"))
		start := time.Now()
		err := c.RequestPosition(t.Context(), testPositionRequest())
		if status.Code(err) != codes.InvalidArgument || time.Since(start) != 0 || c.CheckAvailable() != nil {
			t.Fatalf("invalid input triggered retry or breaker: %v", err)
		}
	})
}

func TestCancelPushDuringRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, mock, _ := protectedTestClient(t, 2, 2)
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "offline"))
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() { result <- c.RequestPosition(ctx, testPositionRequest()) }()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) || c.CheckAvailable() != nil {
			t.Fatalf("cancelled retry: %v", err)
		}
	})
}
