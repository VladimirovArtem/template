package grpcserver

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	reflectionv1alpha "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"

	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/logging"
)

type middleware struct {
	logger     *slog.Logger
	tracer     trace.Tracer
	duration   metric.Float64Histogram
	controlCtx context.Context
}

func (m *middleware) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var response any
	err := m.handle(ctx, info.FullMethod, func(ctx context.Context) error {
		var err error
		response, err = handler(ctx, req)

		return err
	})

	return response, err
}

func (m *middleware) stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	ctx := stream.Context()
	reflection := info.FullMethod == reflectionv1.ServerReflection_ServerReflectionInfo_FullMethodName ||
		info.FullMethod == reflectionv1alpha.ServerReflection_ServerReflectionInfo_FullMethodName
	if reflection || info.FullMethod == healthv1.Health_Watch_FullMethodName {
		controlCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(m.controlCtx, cancel)
		defer stop()
		ctx = controlCtx
	}

	return m.handle(ctx, info.FullMethod, func(ctx context.Context) error {
		wrapped := serverStream{ServerStream: stream, ctx: ctx}
		if reflection {
			return serveReflection(ctx, func() error { return handler(srv, wrapped) })
		}

		return handler(srv, wrapped)
	})
}

func serveReflection(ctx context.Context, handler func() error) error {
	result := make(chan error, 1)
	go func() {
		defer func() {
			if recover() != nil {
				result <- logging.ErrPanic
			}
		}()
		result <- handler()
	}()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		// Returning closes the transport stream and unblocks reflection's Send or Recv.
		return status.FromContextError(ctx.Err()).Err()
	}
}

type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStream) Context() context.Context { return s.ctx }

func (m *middleware) handle(ctx context.Context, fullMethod string, next func(context.Context) error) (err error) {
	started := time.Now()
	service, method, _ := strings.Cut(strings.TrimPrefix(fullMethod, "/"), "/")
	methodAttr := attribute.String("rpc.method", method)
	ctx, span := m.tracer.Start(extractTraceContext(ctx), service+"/"+method, trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), attribute.String("rpc.service", service), methodAttr))
	defer span.End()
	defer func() {
		var stack []byte
		if recover() != nil {
			err, stack = logging.ErrPanic, debug.Stack()
		}
		cause := err
		if service == tripv1.TripService_ServiceDesc.ServiceName || errors.Is(cause, logging.ErrPanic) {
			err = toStatus(ctx, cause)
		}
		code := status.Code(err)
		codeAttr := attribute.Int("rpc.grpc.status_code", int(code))
		span.SetAttributes(codeAttr)
		if code != codes.OK {
			span.SetStatus(otelcodes.Error, code.String())
		}
		seconds := time.Since(started).Seconds()
		m.duration.Record(ctx, seconds, metric.WithAttributes(methodAttr, codeAttr))

		level := slog.LevelInfo
		attrs := []slog.Attr{
			slog.String("rpc.service", service), slog.String(string(methodAttr.Key), method),
			slog.Int(string(codeAttr.Key), int(code)), slog.Float64("duration_ms", seconds*1000),
		}
		if code == codes.Internal {
			level = slog.LevelError
			attrs = append(attrs, logging.ErrorAttrs(cause)...)
			span.RecordError(logging.SafeError{Cause: cause})
		}
		if len(stack) != 0 {
			attrs = append(attrs, slog.String("stack", string(stack)))
		}
		m.logger.LogAttrs(ctx, level, "gRPC request handled", attrs...)
	}()

	return next(ctx)
}

func extractTraceContext(ctx context.Context) context.Context {
	propagator := propagation.TraceContext{}
	md, _ := metadata.FromIncomingContext(ctx)
	carrier := propagation.MapCarrier{}

	for _, key := range propagator.Fields() {
		if values := md.Get(key); len(values) != 0 {
			carrier.Set(key, values[0])
		}
	}

	return propagator.Extract(ctx, carrier)
}
