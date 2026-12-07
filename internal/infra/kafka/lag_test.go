package kafka_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/VladimirovArtem/template/internal/infra/kafka"
)

type capturedExport struct {
	metrics chan map[string]int64
}

func (*capturedExport) Temporality(kind sdkmetric.InstrumentKind) metricdata.Temporality {
	return sdkmetric.DefaultTemporalitySelector(kind)
}

func (*capturedExport) Aggregation(kind sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(kind)
}

func (e *capturedExport) Export(ctx context.Context, data *metricdata.ResourceMetrics) error {
	values := make(map[string]int64)
	for _, scope := range data.ScopeMetrics {
		for _, item := range scope.Metrics {
			values[item.Name] = 0
			if sum, ok := item.Data.(metricdata.Sum[int64]); ok && len(sum.DataPoints) == 1 {
				values[item.Name] = sum.DataPoints[0].Value
			}
		}
	}
	select {
	case e.metrics <- values:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (*capturedExport) ForceFlush(context.Context) error { return nil }
func (*capturedExport) Shutdown(context.Context) error   { return nil }

func TestUnavailableKafkaDoesNotBlockMetricExport(t *testing.T) {
	broker, err := kgo.NewClient(kgo.SeedBrokers("broker.invalid:9092"), kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("broker connection refused")
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(broker.Close)
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	exporter := &capturedExport{metrics: make(chan map[string]int64, 2)}
	reader := sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(time.Hour))
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := provider.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := kafka.RegisterConsumerLag(provider, broker, "trip-service", "trip.commands.v1", 50*time.Millisecond, logger); err != nil {
		t.Fatal(err)
	}
	const independent = "test.independent.counter"
	counter, err := provider.Meter("test").Int64Counter(independent)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	counter.Add(ctx, 7)
	if err := provider.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case values := <-exporter.metrics:
		if len(values) != 1 || values[independent] != 7 {
			t.Fatalf("exported metrics = %v, want only the independent counter", values)
		}
	case <-ctx.Done():
		t.Fatal("no metrics exported during Kafka outage")
	}
	if text := logs.String(); !strings.Contains(text, "\"level\":\"WARN\"") || !strings.Contains(text, "skip Kafka consumer lag measurement") {
		t.Fatalf("missing lag warning: %s", text)
	}
}
