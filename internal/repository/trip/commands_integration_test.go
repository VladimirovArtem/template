//go:build integration

package trip_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/VladimirovArtem/template/internal/config"
	"github.com/VladimirovArtem/template/internal/consumer/tripcommands"
	"github.com/VladimirovArtem/template/internal/infra/kafka"
	"github.com/VladimirovArtem/template/internal/infra/postgres/transaction"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/model"
	repository "github.com/VladimirovArtem/template/internal/repository/trip"
	"github.com/VladimirovArtem/template/internal/usecase/trip/create"
)

type failingInbox struct {
	*repository.Repository
	err error
}

func (s failingInbox) SaveCommand(context.Context, uuid.UUID, uuid.UUID) error { return s.err }

func TestCommandRollbackAndConcurrentDuplicate(t *testing.T) {
	ctx := testContext(t)
	repo := repository.New(testPool, queryTimeout)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	tx := transaction.New(testPool, queryTimeout, logger)
	creator := create.New(repo, tx, uuid.New, time.Now, testEvents)
	input := newInput(t)
	id := uuid.New()
	writeErr := errors.New("inbox write failed")
	failing := create.NewCommands(creator, failingInbox{Repository: repo, err: writeErr})
	if _, err := failing.Execute(ctx, id, input); !errors.Is(err, writeErr) {
		t.Fatalf("command error = %v, want inbox failure", err)
	}
	var trips, commands int
	if err := testPool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM trips WHERE driver_id = $1),
		(SELECT count(*) FROM processed_commands WHERE command_id = $2)`, input.DriverID, id).Scan(&trips, &commands); err != nil {
		t.Fatal(err)
	}
	if trips != 0 || commands != 0 {
		t.Fatalf("rollback left %d trips and %d inbox entries", trips, commands)
	}

	usecase := create.NewCommands(creator, repo)
	const attempts = 4
	type outcome struct {
		duplicate bool
		err       error
	}
	start, results := make(chan struct{}), make(chan outcome, attempts)
	var workers sync.WaitGroup
	for range attempts {
		workers.Go(func() {
			<-start
			duplicate, err := usecase.Execute(ctx, id, input)
			results <- outcome{duplicate, err}
		})
	}
	close(start)
	workers.Wait()
	close(results)
	var created int
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if !result.duplicate {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("%d creations for one command ID", created)
	}
	checkStoredCommand(t, ctx, id, input)
}

const kafkaTestBatchLimit = 1 << 20

func TestKafkaCommandsCreateTripsAndDLQ(t *testing.T) {
	brokers := os.Getenv("TRIPGO_TEST_BROKERS")
	if brokers == "" {
		t.Skip("set TRIPGO_TEST_BROKERS to run the Kafka integration test")
	}
	ctx := testContext(t)
	adminClient, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ProducerBatchMaxBytes(kafkaTestBatchLimit), kgo.ProducerBatchCompression(kgo.NoCompression()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(adminClient.Close)
	admin := kadm.NewClient(adminClient)
	suffix := uuid.NewString()
	topic, dlq, group := "trip.commands."+suffix, "trip.commands.dlq."+suffix, "trip-service-"+suffix
	limit := strconv.Itoa(kafkaTestBatchLimit)
	for _, name := range []string{topic, dlq} {
		if _, err := admin.CreateTopic(ctx, 1, 1, map[string]*string{"max.message.bytes": &limit}, name); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
			defer cancel()
			if _, err := admin.DeleteTopics(ctx, name); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		if _, err := admin.DeleteGroups(ctx, group); err != nil {
			t.Error(err)
		}
	})
	checkKafkaCommands(t, ctx, adminClient, strings.Split(brokers, ","), topic, dlq, group)
}

func checkKafkaCommands(t *testing.T, ctx context.Context, producer *kgo.Client, brokers []string, topic, dlq, group string) {
	t.Helper()
	first, next := newInput(t), newInput(t)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	repo := repository.New(testPool, queryTimeout)
	tx := transaction.New(testPool, queryTimeout, logger)
	commands := create.NewCommands(create.New(repo, tx, uuid.New, time.Now, testEvents), repo)
	client, err := kafka.NewClient(context.WithoutCancel(ctx), brokers, group, topic, dlq)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	policy, err := retry.New(config.Retry{MaxAttempts: 1}, logger, metricnoop.NewMeterProvider())
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := tripcommands.New(client, commands, dlq, queryTimeout, logger, tracenoop.NewTracerProvider(), metricnoop.NewMeterProvider(), policy)
	if err != nil {
		t.Fatal(err)
	}
	stop, _ := consumer.Start(ctx)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		stop(ctx)
		if err := client.LeaveGroupContext(ctx); err != nil {
			t.Error(err)
		}
	})

	firstID, busyID, nextID := uuid.New(), uuid.New(), uuid.New()
	firstRecord := kafkaCommand(t, topic, firstID, first)
	duplicate := kafkaCommand(t, topic, firstID, first)
	busy := kafkaCommand(t, topic, busyID, first)
	invalid := &kgo.Record{Topic: topic, Key: []byte(next.DriverID.String()), Value: []byte("{"), Headers: []kgo.RecordHeader{{Key: "source", Value: []byte("integration")}}}
	large := &kgo.Record{Topic: topic, Key: invalid.Key, Value: append(bytes.Repeat([]byte{' '}, 999_850), '{'), Headers: invalid.Headers}
	// This fits the source batch, while the extra DLQ headers push it over the broker's limit.
	tooLarge := &kgo.Record{Topic: topic, Key: invalid.Key, Value: make([]byte, kafkaTestBatchLimit-150), Headers: invalid.Headers}
	if _, err := rand.Read(tooLarge.Value); err != nil {
		t.Fatal(err)
	}
	tooLarge.Value[0] = '{'
	tooLarge.Value[1] = '!'
	last := kafkaCommand(t, topic, nextID, next)
	if err := producer.ProduceSync(ctx, firstRecord, duplicate, busy, invalid, large, tooLarge, last).FirstErr(); err != nil {
		t.Fatal(err)
	}
	awaitCommittedOffset(t, ctx, kadm.NewClient(producer), group, topic, last.Offset+1)
	checkStoredCommand(t, ctx, firstID, first)
	checkStoredCommand(t, ctx, nextID, next)
	var busySaved bool
	if err := testPool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id = $1)", busyID).Scan(&busySaved); err != nil || busySaved {
		t.Fatalf("busy command inbox entry = %v, error=%v", busySaved, err)
	}
	checkKafkaDLQ(t, ctx, brokers, dlq, busy, tooLarge, invalid, large)
	checkKafkaLag(t, ctx, client, group, topic)
}

func kafkaCommand(t *testing.T, topic string, id uuid.UUID, input model.CreateTripInput) *kgo.Record {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"command_id": id, "user_id": input.UserID, "driver_id": input.DriverID, "price": input.Price,
		"start_point": map[string]float64{"latitude": input.StartPoint.Latitude, "longitude": input.StartPoint.Longitude},
		"end_point":   map[string]float64{"latitude": input.EndPoint.Latitude, "longitude": input.EndPoint.Longitude},
		"issued_at":   time.Now().UTC(), "ignored_field": 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: topic, Key: []byte(input.DriverID.String()), Value: body}
}

func awaitCommittedOffset(t *testing.T, ctx context.Context, admin *kadm.Client, group, topic string, want int64) {
	t.Helper()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		offsets, err := admin.FetchOffsets(ctx, group)
		if offset, ok := offsets.Lookup(topic, 0); err == nil && ok && offset.Err == nil && offset.At == want {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("waiting for committed offset %d: %v", want, ctx.Err())
		}
	}
}

func checkStoredCommand(t *testing.T, ctx context.Context, id uuid.UUID, input model.CreateTripInput) {
	t.Helper()
	var gotID, gotUser uuid.UUID
	var price int64
	var histories int
	err := testPool.QueryRow(ctx, `SELECT t.id, t.user_id, t.price,
		(SELECT count(*) FROM trip_status_history WHERE trip_id = t.id AND to_status = 'active')
		FROM processed_commands c JOIN trips t ON c.trip_id = t.id
		WHERE c.command_id = $1 AND t.driver_id = $2`, id, input.DriverID).Scan(&gotID, &gotUser, &price, &histories)
	if err != nil || gotID == uuid.Nil || gotUser != input.UserID || price != input.Price || histories != 1 {
		t.Fatalf("unexpected saved trip for %s: %v, id=%s user=%s price=%d history=%d", id, err, gotID, gotUser, price, histories)
	}
}

func checkKafkaDLQ(t *testing.T, ctx context.Context, brokers []string, dlq string, busy, fragmented *kgo.Record, invalid ...*kgo.Record) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		dlq: {0: kgo.NewOffset().AtStart()},
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for i, want := range append([]*kgo.Record{busy}, invalid...) {
		reason := "invalid_command"
		if i == 0 {
			reason = "driver_busy"
		}
		got, headers := readKafkaDLQ(t, ctx, client)
		if !bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Value, want.Value) ||
			headers["dlq.reason"] != reason || headers["dlq.original_topic"] != want.Topic || headers["dlq.fragment_index"] != "" {
			t.Fatalf("incorrect DLQ copy for source offset %d, headers=%v, body bytes=%d", want.Offset, headers, len(got.Value))
		}
		for _, header := range want.Headers {
			if headers[header.Key] != string(header.Value) {
				t.Fatalf("incorrect original header %s at offset %d", header.Key, want.Offset)
			}
		}
	}
	checkKafkaDLQFragments(t, ctx, client, fragmented)
}

func readKafkaDLQ(t *testing.T, ctx context.Context, client *kgo.Client) (*kgo.Record, map[string]string) {
	t.Helper()
	fetches := client.PollRecords(ctx, 1)
	records := fetches.Records()
	if err := fetches.Err(); err != nil || len(records) != 1 {
		t.Fatalf("read DLQ: %v, records=%d", err, len(records))
	}
	got := records[0]
	headers := make(map[string]string, len(got.Headers))
	for _, header := range got.Headers {
		headers[header.Key] = string(header.Value)
	}
	return got, headers
}

func checkKafkaDLQFragments(t *testing.T, ctx context.Context, client *kgo.Client, want *kgo.Record) {
	t.Helper()
	var payload bytes.Buffer
	count := 1
	offset := strconv.FormatInt(want.Offset, 10)
	for index := 0; index < count; index++ {
		got, headers := readKafkaDLQ(t, ctx, client)
		if index == 0 {
			var err error
			count, err = strconv.Atoi(headers["dlq.fragment_count"])
			if err != nil || count < 2 {
				t.Fatalf("expected DLQ fragments for source offset %s, headers=%v", offset, headers)
			}
		}
		if headers["dlq.fragment_index"] != strconv.Itoa(index) || headers["dlq.fragment_count"] != strconv.Itoa(count) ||
			headers["dlq.reason"] != "invalid_command" || headers["dlq.original_topic"] != want.Topic || headers["dlq.original_offset"] != offset {
			t.Fatalf("incorrect DLQ fragment headers: %v", headers)
		}
		payload.Write(got.Value)
	}
	var restored struct {
		Key, Value []byte
		Headers    []struct{ Key, Value []byte }
	}
	if err := json.Unmarshal(payload.Bytes(), &restored); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(restored.Key, want.Key) || !bytes.Equal(restored.Value, want.Value) || len(restored.Headers) != len(want.Headers) {
		t.Fatal("fragments did not preserve the original key, body and headers")
	}
	for i, header := range want.Headers {
		if string(restored.Headers[i].Key) != header.Key || !bytes.Equal(restored.Headers[i].Value, header.Value) {
			t.Fatalf("fragment archive changed header %d at offset %s", i, offset)
		}
	}
}

func checkKafkaLag(t *testing.T, ctx context.Context, client *kgo.Client, group, topic string) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(ctx) }()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	if err := kafka.RegisterConsumerLag(provider, client, group, topic, queryTimeout, logger); err != nil {
		t.Fatal(err)
	}
	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &metrics); err != nil {
		t.Fatal(err)
	}
	if len(metrics.ScopeMetrics) != 1 || len(metrics.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("lag metric missing: %v", metrics)
	}
	item := metrics.ScopeMetrics[0].Metrics[0]
	points := item.Data.(metricdata.Gauge[int64]).DataPoints
	if item.Name != "tripgo.consumer.lag" || len(points) != 1 || points[0].Value != 0 || points[0].Attributes.Len() != 0 {
		t.Fatalf("unexpected consumer lag: %+v", item)
	}
}
