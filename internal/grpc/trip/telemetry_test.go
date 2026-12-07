package trip_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	tripv1 "github.com/VladimirovArtem/template/internal/generated/trip/v1"
	"github.com/VladimirovArtem/template/internal/logging"
)

func TestPanicRecoveryAndTelemetry(t *testing.T) {
	const traceID, parentID = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
	const panicValue = "private panic details"
	var logs bytes.Buffer
	logger := slog.New(logging.Handler{Handler: slog.NewJSONHandler(&logs, nil)}).With("service", "trip-service")
	spans := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		ctx := context.Background()
		if err := errors.Join(traces.Shutdown(ctx), meters.Shutdown(ctx)); err != nil {
			t.Error(err)
		}
	})
	t.Run("panic followed by success", func(t *testing.T) {
		f := startRPC(t, logger, traces, meters)
		id := uuid.New()
		gomock.InOrder(
			f.get.EXPECT().Execute(gomock.Any(), id).Do(func(context.Context, uuid.UUID) { panic(panicValue) }),
			f.get.EXPECT().Execute(gomock.Any(), id).Return(trip.Trip{ID: id}, nil),
		)
		ctx := metadata.AppendToOutgoingContext(f.ctx, "traceparent", "00-"+traceID+"-"+parentID+"-01")
		client := tripv1.NewTripServiceClient(f.conn)
		req := &tripv1.GetTripRequest{TripId: id.String()}
		if _, err := client.GetTrip(ctx, req); status.Code(err) != codes.Internal || strings.Contains(err.Error(), panicValue) {
			t.Fatalf("panic response = %v", err)
		}
		if got, err := client.GetTrip(ctx, req); err != nil || got.GetId() != id.String() {
			t.Fatalf("next request = %v, %v", got, err)
		}
	})
	ended := spans.Ended()
	if len(ended) != 2 || ended[0].Status().Code != otelcodes.Error || ended[1].Status().Code != otelcodes.Unset {
		t.Fatalf("unexpected spans: %v", ended)
	}
	for _, span := range ended {
		if span.SpanKind() != trace.SpanKindServer || span.SpanContext().TraceID().String() != traceID ||
			span.Parent().SpanID().String() != parentID {
			t.Fatalf("missing server trace context: %v", span)
		}
	}
	durations := checkRequestLogs(t, logs.String(), ended, panicValue)
	checkDurationMetric(t, reader, durations)
}

func checkRequestLogs(t *testing.T, data string, spans []sdktrace.ReadOnlySpan, panicValue string) map[int64]float64 {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(data), "\n")
	if len(lines) != 2 || strings.Contains(data, panicValue) {
		t.Fatalf("unexpected log output: %s", data)
	}
	durations := make(map[int64]float64, len(lines))
	for i, line := range lines {
		var entry struct {
			TraceID    string  `json:"trace_id"`
			SpanID     string  `json:"span_id"`
			Level      string  `json:"level"`
			Method     string  `json:"rpc.method"`
			Service    string  `json:"service"`
			Stack      string  `json:"stack"`
			DurationMS float64 `json:"duration_ms"`
			Code       int64   `json:"rpc.grpc.status_code"`
		}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		span := spans[i].SpanContext()
		if entry.TraceID != span.TraceID().String() || entry.SpanID != span.SpanID().String() ||
			entry.Service != "trip-service" || entry.Method != "GetTrip" {
			t.Fatalf("incorrect log metadata: %+v", entry)
		}
		if i == 0 && (entry.Level != "ERROR" || entry.Code != int64(codes.Internal) || entry.Stack == "") {
			t.Fatalf("missing panic diagnostics: %+v", entry)
		}
		if i == 1 && (entry.Level != "INFO" || entry.Code != int64(codes.OK)) {
			t.Fatalf("incorrect success log: %+v", entry)
		}
		durations[entry.Code] = entry.DurationMS
	}
	return durations
}

func checkDurationMetric(t *testing.T, reader *sdkmetric.ManualReader, durations map[int64]float64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	if len(data.ScopeMetrics) != 1 || len(data.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("unexpected metrics: %v", data.ScopeMetrics)
	}
	metric := data.ScopeMetrics[0].Metrics[0]
	histogram, ok := metric.Data.(metricdata.Histogram[float64])
	if !ok || metric.Name != "rpc.server.duration" || metric.Unit != "s" || len(histogram.DataPoints) != len(durations) {
		t.Fatalf("incorrect RPC histogram: %+v", metric)
	}
	for _, point := range histogram.DataPoints {
		method, hasMethod := point.Attributes.Value("rpc.method")
		code, hasCode := point.Attributes.Value("rpc.grpc.status_code")
		logged, found := durations[code.AsInt64()]
		if !hasMethod || !hasCode || !found || method.AsString() != "GetTrip" || point.Attributes.Len() != 2 ||
			point.Count != 1 || point.Sum*1000 != logged {
			t.Fatalf("incorrect RPC histogram point: %+v", point)
		}
	}
}
