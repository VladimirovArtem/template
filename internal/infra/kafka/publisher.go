package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

const (
	destination = attribute.Key("messaging.destination.name")
)

type Publisher struct {
	client    recordProducer
	topic     string
	timeout   time.Duration
	tracer    trace.Tracer
	duration  metric.Float64Histogram
	published metric.Int64Counter
}

func NewPublisher(client recordProducer, topic string, timeout time.Duration,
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
		client: client, topic: topic, timeout: timeout,
		tracer: traces.Tracer(scope), duration: duration, published: published,
	}, nil
}

func (p *Publisher) Publish(ctx context.Context, event model.OutboxEvent) error {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	topicAttr := destination.String(p.topic)
	ctx, span := p.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), topicAttr))
	defer span.End()
	err := p.publish(ctx, event)
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(topicAttr))
	result := "ok"
	if err != nil {
		result = "error"
		span.SetStatus(codes.Error, "publish trip event failed")
		span.RecordError(logging.SafeError{Cause: err})
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.Type), attribute.String("result", result)))

	return err
}

func (p *Publisher) publish(ctx context.Context, event model.OutboxEvent) error {
	headers := []kgo.RecordHeader{
		{Key: "event_type", Value: []byte(event.Type)},
		{Key: "event_id", Value: []byte(event.ID.String())},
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
		Topic: p.topic, Key: []byte(event.AggregateID.String()), Value: event.Payload, Headers: headers,
	})
}
