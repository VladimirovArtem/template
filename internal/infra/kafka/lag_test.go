package kafka_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/VladimirovArtem/template/internal/infra/kafka"
)

func TestUnavailableKafkaDoesNotBlockMetricExport(t *testing.T) {
	const (
		counterName        = "test.independent.counter"
		counterValue int64 = 7
		lagTimeout         = 50 * time.Millisecond
	)

	broker := unavailableBroker(t)
	provider, exporter := newMetricExporter(t)

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	err := kafka.RegisterConsumerLag(provider, broker, "trip-service", "trip.commands.v1", lagTimeout, logger)
	require.NoError(t, err)

	counter, err := provider.Meter("test").Int64Counter(counterName)
	require.NoError(t, err)
	counter.Add(t.Context(), counterValue)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	require.NoError(t, provider.ForceFlush(ctx))

	select {
	case metrics := <-exporter.metrics:
		assert.Equal(t, map[string]int64{counterName: counterValue}, metrics)
	case <-ctx.Done():
		t.Fatal("no metrics exported during Kafka outage")
	}

	assert.Contains(t, logs.String(), `"level":"WARN"`)
	assert.Contains(t, logs.String(), "skip Kafka consumer lag measurement")
}

func unavailableBroker(t *testing.T) *kgo.Client {
	t.Helper()

	broker, err := kgo.NewClient(
		kgo.SeedBrokers("broker.invalid:9092"),
		kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("broker connection refused")
		}),
	)
	require.NoError(t, err)
	t.Cleanup(broker.Close)

	return broker
}

type capturedExport struct {
	metrics chan map[string]int64
}

func newMetricExporter(t *testing.T) (*sdkmetric.MeterProvider, *capturedExport) {
	t.Helper()

	exporter := &capturedExport{metrics: make(chan map[string]int64, 1)}
	reader := sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(time.Hour))
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		assert.NoError(t, provider.Shutdown(ctx))
	})

	return provider, exporter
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
