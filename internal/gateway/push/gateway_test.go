package push

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pushv1 "github.com/VladimirovArtem/template/internal/generated/push/v1"
	"github.com/VladimirovArtem/template/internal/model"
)

const gatewayTestBudget = 20 * time.Second

type testPushServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s *testPushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

func startPushTestServer(t *testing.T, stub *testPushServer) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, stub)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	return listener.Addr().String()
}

func newTestGateway(t *testing.T, addr string, timeout time.Duration) (*Gateway, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := meters.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	gateway, err := New(addr, timeout, tracenoop.NewTracerProvider(), meters)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gateway.Close() })
	return gateway, reader
}

func gatewayContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), gatewayTestBudget)
	t.Cleanup(cancel)
	return ctx
}

func testPositionRequest() model.PositionRequest {
	return model.PositionRequest{RequestID: uuid.New(), TripID: uuid.New(), DriverID: uuid.New()}
}

func TestGatewayRequestAndStatuses(t *testing.T) {
	t.Parallel()
	ctx := gatewayContext(t)
	type testCase struct {
		input model.PositionRequest
		code  codes.Code
	}
	expected := []testCase{
		{testPositionRequest(), codes.OK},
		{testPositionRequest(), codes.Unavailable},
		{testPositionRequest(), codes.DeadlineExceeded},
		{testPositionRequest(), codes.ResourceExhausted},
	}
	cases := make(map[string]testCase, len(expected))
	for _, tt := range expected {
		cases[tt.input.RequestID.String()] = tt
	}
	peers := make(chan string, len(expected)+1)
	addr := startPushTestServer(t, &testPushServer{send: func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		tt, ok := cases[req.GetRequestId()]
		want := &pushv1.SendPushRequest{
			RequestId: tt.input.RequestID.String(), RecipientId: tt.input.DriverID.String(),
			Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, Data: map[string]string{"trip_id": tt.input.TripID.String()},
		}
		if !ok || !proto.Equal(req, want) {
			t.Errorf("SendPush request = %v, want %v", req, want)
		}
		client, ok := peer.FromContext(ctx)
		if !ok {
			t.Error("Push server has no client address")
		} else {
			peers <- client.Addr.String()
		}
		if tt.code != codes.OK {
			return nil, status.Error(tt.code, "private response payload")
		}
		return &pushv1.SendPushResponse{MessageId: "accepted"}, nil
	}})
	gateway, reader := newTestGateway(t, addr, gatewayTestBudget)
	var firstPeer string
	for _, tt := range expected {
		if err := gateway.RequestPosition(ctx, tt.input); status.Code(err) != tt.code {
			t.Fatalf("SendPush error = %v, want %s", err, tt.code)
		}
		if len(peers) != 1 {
			t.Fatalf("calls per request = %d, want 1", len(peers))
		}
		address := <-peers
		if firstPeer == "" {
			firstPeer = address
		}
		if address != firstPeer {
			t.Fatalf("client address changed from %s to %s", firstPeer, address)
		}
	}
	assertRPCDurations(t, reader, codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted)
	if err := gateway.Close(); err != nil {
		t.Fatal(err)
	}
	if gateway.conn.GetState() != connectivity.Shutdown {
		t.Fatal("Push connection remains open")
	}
}

func TestGatewayTimeout(t *testing.T) {
	t.Parallel()
	ctx := gatewayContext(t)
	const timeout = 250 * time.Millisecond
	canceled := make(chan error, 1)
	addr := startPushTestServer(t, &testPushServer{send: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 2*timeout {
			t.Error("SendPush deadline did not use the gateway timeout")
		}
		<-ctx.Done()
		canceled <- ctx.Err()
		return nil, ctx.Err()
	}})
	gateway, reader := newTestGateway(t, addr, timeout)
	if err := gateway.RequestPosition(ctx, testPositionRequest()); status.Code(err) != codes.DeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SendPush timeout = %v", err)
	}
	select {
	case err := <-canceled:
		if err == nil {
			t.Fatal("server call survived client timeout")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertRPCDurations(t, reader, codes.DeadlineExceeded)
}

func TestGatewayCancellation(t *testing.T) {
	t.Parallel()
	ctx := gatewayContext(t)
	entered, serverDone := make(chan struct{}), make(chan struct{})
	addr := startPushTestServer(t, &testPushServer{send: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		close(entered)
		<-ctx.Done()
		close(serverDone)
		return nil, ctx.Err()
	}})
	gateway, reader := newTestGateway(t, addr, gatewayTestBudget)
	requestCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- gateway.RequestPosition(requestCtx, testPositionRequest()) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	select {
	case err := <-done:
		if status.Code(err) != codes.Canceled || !errors.Is(err, context.Canceled) {
			t.Fatalf("SendPush cancellation = %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-serverDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertRPCDurations(t, reader, codes.Canceled)
}

func TestGatewayRejectsNonPositiveTimeout(t *testing.T) {
	meters := sdkmetric.NewMeterProvider()
	t.Cleanup(func() { _ = meters.Shutdown(context.Background()) })
	if gateway, err := New("push.invalid:9095", 0, tracenoop.NewTracerProvider(), meters); err == nil || gateway != nil {
		t.Fatalf("gateway = %v, error = %v", gateway, err)
	}
}

func assertRPCDurations(t *testing.T, reader *sdkmetric.ManualReader, expected ...codes.Code) {
	t.Helper()
	var output metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &output); err != nil {
		t.Fatal(err)
	}
	if len(output.ScopeMetrics) != 1 || len(output.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("unexpected Push metrics: %v", output.ScopeMetrics)
	}
	item := output.ScopeMetrics[0].Metrics[0]
	histogram, ok := item.Data.(metricdata.Histogram[float64])
	if !ok || item.Name != "rpc.client.duration" || item.Unit != "s" || len(histogram.DataPoints) != len(expected) {
		t.Fatalf("Push duration metric: %+v", item)
	}
	want := make(map[int64]bool, len(expected))
	for _, code := range expected {
		want[int64(code)] = true
	}
	for _, point := range histogram.DataPoints {
		method, hasMethod := point.Attributes.Value("rpc.method")
		code, hasCode := point.Attributes.Value("rpc.grpc.status_code")
		if !hasMethod || !hasCode || method.AsString() != "SendPush" || !want[code.AsInt64()] || point.Attributes.Len() != 2 ||
			point.Count != 1 || point.Sum < 0 {
			t.Fatalf("Push duration data point: %+v", point)
		}
		delete(want, code.AsInt64())
	}
}
