package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/logging"
)

const (
	tripCompleted = "trip.completed"
	destination   = attribute.Key("messaging.destination.name")
)

type Publisher struct {
	client    recordProducer
	topic     string
	timeout   time.Duration
	logger    *slog.Logger
	tracer    trace.Tracer
	duration  metric.Float64Histogram
	published metric.Int64Counter
}

func NewPublisher(client recordProducer, topic string, timeout time.Duration, logger *slog.Logger,
	traces trace.TracerProvider, meters metric.MeterProvider,
) (*Publisher, error) {
	if topic == "" || timeout <= 0 {
		return nil, errors.New("publisher requires a topic and a positive timeout")
	}

	const scope = "tripgo/kafka"
	meter := meters.Meter(scope)
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 10))
	if err != nil {
		return nil, fmt.Errorf("create Kafka publish duration histogram: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create published events counter: %w", err)
	}

	return &Publisher{
		client: client, topic: topic, timeout: timeout, logger: logger,
		tracer: traces.Tracer(scope), duration: duration, published: published,
	}, nil
}

type completedEvent struct {
	EventID    string    `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func (p *Publisher) PublishCompleted(ctx context.Context, completed trip.Trip) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	topicAttr := destination.String(p.topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), topicAttr))
	defer span.End()
	eventID := uuid.NewString()
	err := p.publish(ctx, eventID, completed, started.UTC())
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(topicAttr))
	result := "ok"
	if err != nil {
		result = "error"
		span.SetStatus(codes.Error, "publish trip event failed")
		span.RecordError(logging.SafeError{Cause: err})
		attrs := append(logging.ErrorAttrs(err),
			slog.String("topic", p.topic), slog.String("event_type", tripCompleted),
			slog.String("event_id", eventID), slog.String("trip_id", completed.ID.String()),
		)
		p.logger.LogAttrs(ctx, slog.LevelError, "trip event publish failed", attrs...)
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", tripCompleted), attribute.String("result", result)))
}

func (p *Publisher) publish(ctx context.Context, eventID string, completed trip.Trip, occurredAt time.Time) error {
	if completed.FinishedAt == nil {
		return errors.New("completed trip has no finish time")
	}
	body, err := json.Marshal(completedEvent{
		EventID: eventID, EventType: tripCompleted, TripID: completed.ID, UserID: completed.UserID, DriverID: completed.DriverID,
		Price: completed.Price, StartedAt: completed.StartedAt.UTC(), FinishedAt: completed.FinishedAt.UTC(), OccurredAt: occurredAt,
	})
	if err != nil {
		return fmt.Errorf("encode trip completed event: %w", err)
	}
	headers := []kgo.RecordHeader{
		{Key: "event_type", Value: []byte(tripCompleted)},
		{Key: "event_id", Value: []byte(eventID)},
		{Key: "content-type", Value: []byte("application/json")},
	}
	propagator := propagation.TraceContext{}
	carrier := propagation.MapCarrier{}
	propagator.Inject(ctx, carrier)

	for _, key := range propagator.Fields() {
		if value := carrier.Get(key); value != "" {
			headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
		}
	}

	return Produce(ctx, p.client, &kgo.Record{
		Topic: p.topic, Key: []byte(completed.ID.String()), Value: body, Headers: headers,
	})
}
