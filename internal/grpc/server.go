package grpcserver

import (
	"context"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
)

// New returns the server and a callback to end health and reflection streams before GracefulStop.
func New(ctx context.Context, service tripv1.TripServiceServer, logger *slog.Logger, traces trace.TracerProvider, meters metric.MeterProvider) (*grpc.Server, func(), error) {
	const scope = "tripgo/grpc"
	duration, err := meters.Meter(scope).Float64Histogram("rpc.server.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 10))
	if err != nil {
		return nil, nil, fmt.Errorf("create RPC duration histogram: %w", err)
	}
	controlCtx, cancelControlStreams := context.WithCancel(context.WithoutCancel(ctx))
	m := middleware{logger: logger, tracer: traces.Tracer(scope), duration: duration, controlCtx: controlCtx}
	server := grpc.NewServer(grpc.UnaryInterceptor(m.unary), grpc.StreamInterceptor(m.stream))
	tripv1.RegisterTripServiceServer(server, service)
	healthServer := health.NewServer()
	healthServer.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, healthServer)
	reflection.Register(server)

	return server, func() {
		healthServer.Shutdown()
		cancelControlStreams()
	}, nil
}
