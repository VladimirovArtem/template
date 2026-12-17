//go:build integration

package trip_test

import (
	"context"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/VladimirovArtem/template/internal/infra/kafka"
)

func TestOutboxKafkaDialRecovery(t *testing.T) {
	brokers := os.Getenv("TRIPGO_TEST_BROKERS")
	if brokers == "" {
		t.Skip("set TRIPGO_TEST_BROKERS to run the Kafka integration test")
	}
	seed := kgo.SeedBrokers(strings.Split(brokers, ",")...)
	client, err := kgo.NewClient(seed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	topic := "trip.events." + uuid.NewString()
	if _, err := admin.CreateTopic(testContext(t), 1, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if _, err := admin.DeleteTopics(ctx, topic); err != nil {
			t.Error(err)
		}
	})
	for _, cause := range []error{
		syscall.ECONNREFUSED, syscall.ENETUNREACH, syscall.EHOSTUNREACH,
		syscall.EADDRNOTAVAIL, syscall.ENOBUFS, syscall.EMFILE,
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			ctx := testContext(t)
			var online atomic.Bool
			dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
				if !online.Load() {
					return nil, &net.OpError{Op: "dial", Net: network, Err: os.NewSyscallError("connect", cause)}
				}
				return (&net.Dialer{}).DialContext(ctx, network, addr)
			}
			broker, err := kgo.NewClient(seed, kgo.Dialer(dial), kgo.RecordRetries(0), kgo.AllowIdempotentProduceCancellation())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(broker.Close)
			sender, err := kafka.NewPublisher(broker, topic, 3*time.Second, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider())
			if err != nil {
				t.Fatal(err)
			}
			id := enqueueCompletion(t, ctx)
			worker := newPublisherWithDelay(t, sender.Publish, 100*time.Millisecond)
			worker.Poll(ctx)
			var reason string
			var scheduled bool
			err = testPool.QueryRow(ctx, `SELECT last_error, attempts=1 AND published_at IS NULL AND isfinite(next_attempt_at)
				FROM outbox_events WHERE id=$1`, id).Scan(&reason, &scheduled)
			if err != nil || reason != "connection_error" || !scheduled {
				t.Fatalf("dial error: reason=%q scheduled=%t err=%v", reason, scheduled, err)
			}
			online.Store(true)
			ticker := time.NewTicker(50 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					t.Fatal("event was not delivered after reconnect")
				case <-ticker.C:
					worker.Poll(ctx)
					var published bool
					if err := testPool.QueryRow(ctx, "SELECT published_at IS NOT NULL AND last_error IS NULL FROM outbox_events WHERE id=$1", id).Scan(&published); err != nil {
						t.Fatal(err)
					}
					if published {
						return
					}
				}
			}
		})
	}
}
