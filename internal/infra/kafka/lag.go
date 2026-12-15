package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"

	"github.com/VladimirovArtem/template/internal/logging"
)

func RegisterConsumerLag(provider metric.MeterProvider, client *kgo.Client, group, topic string, timeout time.Duration, logger *slog.Logger) error {
	admin := kadm.NewClient(client)
	_, err := provider.Meter("tripgo/kafka").Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{record}"),
		metric.WithInt64Callback(func(ctx context.Context, observer metric.Int64Observer) error {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()

			lag, err := readConsumerLag(ctx, admin, group, topic)
			if err != nil {
				attrs := append(logging.ErrorAttrs(err), slog.String("group", group), slog.String("topic", topic))
				logger.LogAttrs(ctx, slog.LevelWarn, "skip Kafka consumer lag measurement", attrs...)

				return nil
			}

			observer.Observe(lag)

			return nil
		}),
	)

	return err
}

func readConsumerLag(ctx context.Context, admin *kadm.Client, group, topic string) (int64, error) {
	groups, err := admin.Lag(ctx, group)
	if err != nil {
		return 0, err
	}

	current, ok := groups[group]
	if !ok {
		return 0, errors.New("group missing from Kafka lag response")
	}
	if err := current.Error(); err != nil {
		return 0, err
	}

	partitions := current.Lag[topic]
	if len(partitions) == 0 {
		return 0, errors.New("topic offsets missing from Kafka lag response")
	}

	var total int64

	for _, partition := range partitions {
		if partition.Err != nil {
			return 0, fmt.Errorf("read Kafka partition offsets: %w", partition.Err)
		}
		if partition.End.Offset < 0 || partition.Lag < 0 {
			return 0, errors.New("partition lag is unavailable")
		}
		total += partition.Lag
	}

	return total, nil
}
