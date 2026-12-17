package push

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/VladimirovArtem/template/internal/generated/push/v1"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

type Gateway struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func New(addr string, timeout time.Duration, traces trace.TracerProvider, meters metric.MeterProvider) (*Gateway, error) {
	if timeout <= 0 {
		return nil, errors.New("push timeout must be positive")
	}
	const scope = "tripgo/push"
	duration, err := meters.Meter(scope).Float64Histogram("rpc.client.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 10))
	if err != nil {
		return nil, fmt.Errorf("create Push RPC duration histogram: %w", err)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, fmt.Errorf("create Push gRPC connection: %w", err)
	}
	return &Gateway{
		conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout, tracer: traces.Tracer(scope), duration: duration,
	}, nil
}

func (g *Gateway) RequestPosition(ctx context.Context, input model.PositionRequest) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	method := attribute.String("rpc.method", "SendPush")
	ctx, span := g.tracer.Start(ctx, strings.TrimPrefix(pushv1.PushService_SendPush_FullMethodName, "/"),
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), attribute.String("rpc.service", pushv1.PushService_ServiceDesc.ServiceName), method))
	defer span.End()
	ctx = injectTraceContext(ctx)
	request := &pushv1.SendPushRequest{
		RequestId:   input.RequestID.String(),
		RecipientId: input.DriverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": input.TripID.String()},
	}
	started := time.Now()
	var headers, trailers metadata.MD
	_, err := g.client.SendPush(ctx, request, grpc.Header(&headers), grpc.Trailer(&trailers))
	code := status.Code(err)
	codeAttr := attribute.Int("rpc.grpc.status_code", int(code))
	g.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(method, codeAttr))
	span.SetAttributes(codeAttr)
	if err == nil {
		return nil
	}
	span.SetStatus(codes.Error, code.String())
	span.RecordError(logging.SafeError{Cause: err})
	// Either side can observe the deadline first.
	switch {
	case code == grpccodes.ResourceExhausted:
		if values := metadata.Join(headers, trailers).Get("retry-after"); len(values) > 0 {
			err = retry.WithRetryAfter(err, values[0])
		}
	case code == grpccodes.DeadlineExceeded:
		err = errors.Join(err, context.DeadlineExceeded)
	case code == grpccodes.Canceled && ctx.Err() == context.Canceled:
		err = errors.Join(err, context.Canceled)
	}
	return fmt.Errorf("send position push: %w", err)
}

func (g *Gateway) Close() error {
	return g.conn.Close()
}

func injectTraceContext(ctx context.Context) context.Context {
	propagator := propagation.TraceContext{}
	carrier := propagation.MapCarrier{}
	propagator.Inject(ctx, carrier)
	md, _ := metadata.FromOutgoingContext(ctx)
	if md == nil {
		md = metadata.MD{}
	}
	for _, key := range propagator.Fields() {
		if value := carrier.Get(key); value != "" {
			md.Set(key, value)
		} else {
			md.Delete(key)
		}
	}
	return metadata.NewOutgoingContext(ctx, md)
}
