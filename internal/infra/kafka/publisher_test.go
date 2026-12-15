package kafka_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/infra/kafka"
	"github.com/VladimirovArtem/template/internal/logging"
)

const (
	topic           = "trip.events.v1"
	eventType       = "trip.completed"
	publishLog      = "trip event publish failed"
	traceparentKey  = "traceparent"
	destinationName = "messaging.destination.name"
)

func newPublisher(t *testing.T, client *MockrecordProducer, timeout time.Duration) (*kafka.Publisher, *bytes.Buffer, *sdkmetric.ManualReader, *tracetest.SpanRecorder) {
	t.Helper()
	logs := &bytes.Buffer{}
	logger := slog.New(logging.Handler{Handler: slog.NewJSONHandler(logs, nil)})
	reader := sdkmetric.NewManualReader()
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		if err := errors.Join(meters.Shutdown(context.Background()), traces.Shutdown(context.Background())); err != nil {
			t.Error(err)
		}
	})
	publisher, err := kafka.NewPublisher(client, topic, timeout, logger, traces, meters)
	if err != nil {
		t.Fatal(err)
	}

	return publisher, logs, reader, recorder
}

func completedTrip() trip.Trip {
	started := time.Date(2026, 12, 6, 12, 0, 0, 123456000, time.FixedZone("MSK", 3*60*60))
	finished := started.Add(time.Hour)

	return trip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 9007199254740993,
		StartedAt: started, FinishedAt: &finished, Status: trip.StatusCompleted,
	}
}

func TestPublishCompleted(t *testing.T) {
	for _, tt := range []struct {
		result string
		err    error
	}{
		{result: "ok"},
		{result: "error", err: kerr.TopicAuthorizationFailed},
	} {
		t.Run(tt.result, func(t *testing.T) {
			client := NewMockrecordProducer(gomock.NewController(t))
			publisher, logs, reader, spans := newPublisher(t, client, time.Second)
			ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{
				traceparentKey: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
				"tracestate":   "vendor=lab",
			})
			completed := completedTrip()

			var sent *kgo.Record
			client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
				Do(func(_ context.Context, record *kgo.Record, resolve func(*kgo.Record, error)) {
					sent = record
					resolve(record, tt.err)
				})
			before := time.Now()
			publisher.PublishCompleted(ctx, completed)
			wireCtx := checkCompletedRecord(t, sent, completed, before)
			ended := spans.Ended()
			if len(ended) != 1 {
				t.Fatalf("finished spans = %d, want 1", len(ended))
			}
			checkPublishSpan(t, ended[0], trace.SpanContextFromContext(ctx), wireCtx, tt.err != nil)
			if tt.err != nil {
				if text := logs.String(); strings.Count(text, publishLog) != 1 || !strings.Contains(text, "\"level\":\"ERROR\"") ||
					!strings.Contains(text, wireCtx.TraceID().String()) {
					t.Fatalf("publish log = %s", text)
				}
			} else if logs.Len() != 0 {
				t.Fatalf("unexpected success log: %s", logs)
			}
			checkPublishMetrics(t, reader, tt.result)
		})
	}
}

func checkCompletedRecord(t *testing.T, record *kgo.Record, completed trip.Trip, before time.Time) trace.SpanContext {
	t.Helper()
	if record == nil || record.Topic != topic || string(record.Key) != completed.ID.String() {
		t.Fatalf("published record = %+v", record)
	}
	decoder := json.NewDecoder(bytes.NewReader(record.Value))
	decoder.UseNumber()

	var fields map[string]any
	if err := decoder.Decode(&fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 9 || fields["event_type"] != eventType || fields["trip_id"] != completed.ID.String() ||
		fields["user_id"] != completed.UserID.String() || fields["driver_id"] != completed.DriverID.String() ||
		fields["price"] != json.Number("9007199254740993") || fields["started_at"] != completed.StartedAt.UTC().Format(time.RFC3339Nano) ||
		fields["finished_at"] != completed.FinishedAt.UTC().Format(time.RFC3339Nano) {
		t.Fatalf("event body = %s", record.Value)
	}
	id, _ := fields["event_id"].(string)
	if eventID, err := uuid.Parse(id); err != nil || eventID == uuid.Nil {
		t.Fatalf("event ID = %q", id)
	}
	wireTime, _ := fields["occurred_at"].(string)
	at, err := time.Parse(time.RFC3339Nano, wireTime)
	if err != nil || !strings.HasSuffix(wireTime, "Z") || at.Before(before) || at.After(time.Now()) {
		t.Fatalf("event occurrence time = %q", wireTime)
	}

	carrier := propagation.MapCarrier{}
	for _, header := range record.Headers {
		carrier.Set(header.Key, string(header.Value))
	}
	if len(record.Headers) != 5 || len(carrier) != 5 || carrier.Get("event_type") != eventType ||
		carrier.Get("event_id") != id || carrier.Get("content-type") != "application/json" || carrier.Get("tracestate") != "vendor=lab" {
		t.Fatalf("record headers = %v", carrier)
	}

	return trace.SpanContextFromContext(propagation.TraceContext{}.Extract(t.Context(), carrier))
}

func checkPublishSpan(t *testing.T, span sdktrace.ReadOnlySpan, parent, wire trace.SpanContext, failed bool) {
	t.Helper()
	if span.Name() != "publish" || span.SpanKind() != trace.SpanKindProducer ||
		span.Parent().SpanID() != parent.SpanID() || wire.TraceID() != parent.TraceID() ||
		wire.SpanID() != span.SpanContext().SpanID() || (span.Status().Code == codes.Error) != failed {
		t.Fatalf("publish span = %v, wire context = %v", span, wire)
	}

	for _, attr := range span.Attributes() {
		if string(attr.Key) == destinationName && attr.Value.AsString() == topic {
			return
		}
	}
	t.Fatal("publish span missing Kafka destination")
}

func TestPublishWaitsForAckWithinDeadline(t *testing.T) {
	client := NewMockrecordProducer(gomock.NewController(t))
	publisher, logs, reader, _ := newPublisher(t, client, 25*time.Millisecond)

	var (
		wireCtx    context.Context
		completion func(*kgo.Record, error)
	)
	client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
		Do(func(ctx context.Context, _ *kgo.Record, resolve func(*kgo.Record, error)) {
			wireCtx, completion = ctx, resolve
		})
	publisher.PublishCompleted(t.Context(), completedTrip())
	if !errors.Is(wireCtx.Err(), context.DeadlineExceeded) || !strings.Contains(logs.String(), "deadline_exceeded") {
		t.Fatalf("unacknowledged publication returned early: %s", logs)
	}
	checkPublishMetrics(t, reader, "error")
	lateAck := make(chan struct{})
	go func() {
		completion(nil, nil)
		close(lateAck)
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	select {
	case <-lateAck:
	case <-ctx.Done():
		t.Fatal("late broker callback blocked after the request returned")
	}
}

func checkPublishMetrics(t *testing.T, reader *sdkmetric.ManualReader, result string) {
	t.Helper()

	var output metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &output); err != nil {
		t.Fatal(err)
	}
	if len(output.ScopeMetrics) != 1 || len(output.ScopeMetrics[0].Metrics) != 2 {
		t.Fatalf("unexpected publish metrics: %v", output.ScopeMetrics)
	}

	for _, item := range output.ScopeMetrics[0].Metrics {
		switch item.Name {
		case "messaging.publish.duration":
			data := item.Data.(metricdata.Histogram[float64])
			if item.Unit != "s" || len(data.DataPoints) != 1 {
				t.Fatalf("publish duration histogram = %+v", item)
			}
			point := data.DataPoints[0]
			name, _ := point.Attributes.Value(destinationName)
			if point.Count != 1 || point.Sum < 0 || point.Attributes.Len() != 1 || name.AsString() != topic {
				t.Fatalf("publish duration data point = %+v", point)
			}
		case "tripgo.events.published":
			data := item.Data.(metricdata.Sum[int64])
			if len(data.DataPoints) != 1 {
				t.Fatalf("published event counter = %+v", item)
			}
			point := data.DataPoints[0]
			kind, _ := point.Attributes.Value("event_type")
			outcome, _ := point.Attributes.Value("result")
			if point.Value != 1 || point.Attributes.Len() != 2 || kind.AsString() != eventType || outcome.AsString() != result {
				t.Fatalf("publish result data point = %+v", point)
			}
		default:
			t.Fatalf("unexpected metric = %+v", item)
		}
	}
}
