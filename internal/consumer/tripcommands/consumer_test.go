package tripcommands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	"github.com/VladimirovArtem/template/internal/domain/trip"
	"github.com/VladimirovArtem/template/internal/logging"
	"github.com/VladimirovArtem/template/internal/model"
)

const (
	commandsTopic = "trip.commands.v1"
	dlqTopic      = "trip.commands.v1.dlq"
)

type fixture struct {
	consumer *Consumer
	client   *Mockclient
	creator  *MocktripCreator
	logs     *bytes.Buffer
	reader   *sdkmetric.ManualReader
	spans    *tracetest.SpanRecorder
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := fixture{
		client: NewMockclient(ctrl), creator: NewMocktripCreator(ctrl), logs: &bytes.Buffer{},
		reader: sdkmetric.NewManualReader(), spans: tracetest.NewSpanRecorder(),
	}
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader))
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(f.spans))
	t.Cleanup(func() {
		if err := errors.Join(traces.Shutdown(context.Background()), meters.Shutdown(context.Background())); err != nil {
			t.Error(err)
		}
	})
	logger := slog.New(logging.Handler{Handler: slog.NewJSONHandler(f.logs, nil)})
	consumer, err := New(f.client, f.creator, dlqTopic, time.Second, logger, traces, meters)
	if err != nil {
		t.Fatal(err)
	}
	f.consumer = consumer

	return f
}

func recordBatch(records ...*kgo.Record) kgo.Fetches {
	partitions := make([]kgo.FetchPartition, 0, len(records))
	for _, record := range records {
		partitions = append(partitions, kgo.FetchPartition{Partition: record.Partition, Records: []*kgo.Record{record}})
	}

	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: commandsTopic, Partitions: partitions}}}}
}

func commandRecord(t *testing.T, id uuid.UUID, input model.CreateTripInput, partition int32, offset int64) *kgo.Record {
	t.Helper()

	return &kgo.Record{
		Topic: commandsTopic, Partition: partition, Offset: offset,
		Key: []byte(input.DriverID.String()), Value: encodeCommand(t, commandBody(id, input)),
	}
}

func TestMalformedCommandGoesToDLQBeforeNextOffset(t *testing.T) {
	f := newFixture(t)

	const parentID, traceID = "00f067aa0ba902b7", "4bf92f3577b34da6a3ce929d0e0e4736"
	id := uuid.New()
	input := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New(), Price: 100}
	bad := &kgo.Record{Topic: commandsTopic, Partition: 2, Offset: 9, Key: []byte(input.DriverID.String()), Value: []byte("{"), Headers: []kgo.RecordHeader{
		{Key: "traceparent", Value: []byte("00-" + traceID + "-" + parentID + "-01")},
		{Key: "source", Value: []byte("test")},
		{Key: "source", Value: []byte("original")},
	}}
	good := commandRecord(t, id, input, bad.Partition, 10)
	repeat := commandRecord(t, id, input, bad.Partition, 11)
	newID := uuid.New()
	busy := commandRecord(t, newID, input, bad.Partition, 12)

	gomock.InOrder(
		f.client.EXPECT().PollRecords(gomock.Any(), maxPollRecords).Return(recordBatch(bad, good, repeat, busy)),
		f.client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, dlq *kgo.Record, ack func(*kgo.Record, error)) {
				checkDLQ(t, dlq, bad, "invalid_command")
				ack(dlq, nil)
			}),
		f.client.EXPECT().CommitRecords(gomock.Any(), bad).Return(nil),
		f.creator.EXPECT().Execute(gomock.Any(), id, input).Return(false, nil),
		f.client.EXPECT().CommitRecords(gomock.Any(), good).Return(nil),
		f.creator.EXPECT().Execute(gomock.Any(), id, input).Return(true, nil),
		f.client.EXPECT().CommitRecords(gomock.Any(), repeat).Return(nil),
		f.creator.EXPECT().Execute(gomock.Any(), newID, input).Return(false, trip.ErrDriverBusy),
		f.client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, dlq *kgo.Record, ack func(*kgo.Record, error)) {
				checkDLQ(t, dlq, busy, "driver_busy")
				ack(dlq, nil)
			}),
		f.client.EXPECT().CommitRecords(gomock.Any(), busy).Return(nil),
		f.client.EXPECT().AllowRebalance(),
	)
	if !f.consumer.poll(t.Context(), t.Context(), make(map[partition]time.Time)) {
		t.Fatal("consumer stopped after a confirmed DLQ write")
	}
	if strings.Count(f.logs.String(), "\"level\":\"ERROR\"") != 2 || strings.Count(f.logs.String(), "trip command sent to DLQ") != 2 {
		t.Fatalf("unexpected DLQ logs: %s", f.logs)
	}
	spans := f.spans.Ended()
	if len(spans) != 4 || spans[0].Name() != "consume" || spans[0].SpanKind() != trace.SpanKindConsumer ||
		spans[0].SpanContext().TraceID().String() != traceID || spans[0].Parent().SpanID().String() != parentID {
		t.Fatalf("unexpected consume spans: %v", spans)
	}
	checkResults(t, f.reader, map[string]int64{"ok": 1, "duplicate": 1, "dlq": 2})
}

func TestCommandPanicUsesDLQ(t *testing.T) {
	for _, test := range []struct {
		name string
		ack  error
	}{
		{name: "confirmed"},
		{name: "unconfirmed", ack: errors.New("DLQ unavailable")},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)

			const panicDetails = "private command panic value"
			id, nextID := uuid.New(), uuid.New()
			input := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New()}
			failed := commandRecord(t, id, input, 0, 3)
			next := commandRecord(t, nextID, input, 0, 4)
			dlq := f.client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
				Do(func(_ context.Context, dlq *kgo.Record, ack func(*kgo.Record, error)) {
					checkDLQ(t, dlq, failed, "processing_error")

					for _, header := range dlq.Headers {
						if bytes.Contains(header.Value, []byte(panicDetails)) {
							t.Error("panic value leaked into DLQ headers")
						}
					}
					ack(dlq, test.ack)
				})
			calls := []any{
				f.client.EXPECT().PollRecords(gomock.Any(), maxPollRecords).Return(recordBatch(failed, next)),
				f.creator.EXPECT().Execute(gomock.Any(), id, input).DoAndReturn(
					func(context.Context, uuid.UUID, model.CreateTripInput) (bool, error) { panic(panicDetails) }),
				dlq,
			}
			if test.ack == nil {
				calls = append(calls,
					f.client.EXPECT().CommitRecords(gomock.Any(), failed).Return(nil),
					f.creator.EXPECT().Execute(gomock.Any(), nextID, input).Return(false, nil),
					f.client.EXPECT().CommitRecords(gomock.Any(), next).Return(nil))
			} else {
				calls = append(calls,
					f.client.EXPECT().PauseFetchPartitions(map[string][]int32{commandsTopic: {failed.Partition}}),
					f.client.EXPECT().SetOffsets(map[string]map[int32]kgo.EpochOffset{
						commandsTopic: {failed.Partition: {Epoch: failed.LeaderEpoch, Offset: failed.Offset}},
					}))
			}
			gomock.InOrder(append(calls, f.client.EXPECT().AllowRebalance())...)

			retryAt := make(map[partition]time.Time)
			if !f.consumer.poll(t.Context(), t.Context(), retryAt) {
				t.Fatal("command panic stopped polling")
			}
			key := partition{topic: commandsTopic, id: failed.Partition}
			if retryAt[key].IsZero() != (test.ack == nil) {
				t.Fatalf("unexpected retry schedule: %v", retryAt)
			}
			if logs := f.logs.String(); strings.Count(logs, "\"level\":\"ERROR\"") != 1 || strings.Contains(logs, panicDetails) {
				t.Fatalf("unexpected logs: %s", logs)
			}
			if test.ack == nil {
				checkResults(t, f.reader, map[string]int64{"dlq": 1, "ok": 1})
			}
		})
	}
}

func TestPollingPanicStopsConsumer(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	const panicDetails = "private polling panic value"
	id := uuid.New()
	input := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New()}
	record := commandRecord(t, id, input, 0, 3)
	left := make(chan struct{})
	gomock.InOrder(
		f.client.EXPECT().PollRecords(gomock.Any(), maxPollRecords).Return(recordBatch(record)),
		f.creator.EXPECT().Execute(gomock.Any(), id, input).Return(false, nil),
		f.client.EXPECT().CommitRecords(gomock.Any(), record).Return(nil),
		f.client.EXPECT().AllowRebalance(),
		f.client.EXPECT().PollRecords(gomock.Any(), maxPollRecords).DoAndReturn(
			func(context.Context, int) kgo.Fetches { panic(panicDetails) }),
		f.client.EXPECT().AllowRebalance(),
		f.client.EXPECT().LeaveGroupContext(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("leaving the consumer group has no timeout")
			}
			close(left)

			return nil
		}),
	)
	stop := f.consumer.Start(ctx)
	defer stop(ctx)

	select {
	case <-left:
	case <-ctx.Done():
		t.Fatal("consumer did not leave its group after a polling panic")
	}
	stop(ctx)
	if logs := f.logs.String(); !strings.Contains(logs, "Kafka consumer stopped after panic") || strings.Contains(logs, panicDetails) {
		t.Fatalf("unexpected logs: %s", logs)
	}
}

func TestKafkaCleanupPanicAfterPollingPanic(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	const privateFault = "private simulated Kafka failure"
	leaving := make(chan struct{})
	gomock.InOrder(
		f.client.EXPECT().PollRecords(gomock.Any(), maxPollRecords).DoAndReturn(
			func(context.Context, int) kgo.Fetches { panic(privateFault) }),
		f.client.EXPECT().AllowRebalance(),
		f.client.EXPECT().LeaveGroupContext(gomock.Any()).DoAndReturn(func(context.Context) error {
			close(leaving)
			panic(privateFault)
		}),
	)
	stop := f.consumer.Start(ctx)
	defer stop(ctx)

	select {
	case <-leaving:
	case <-ctx.Done():
		t.Fatal("consumer did not attempt to leave the group")
	}
	stop(ctx)
	if logs := f.logs.String(); !strings.Contains(logs, "Kafka consumer stopped after panic") ||
		!strings.Contains(logs, "leave Kafka group after panic failed") || strings.Contains(logs, privateFault) {
		t.Fatalf("unexpected logs: %s", logs)
	}
}

func TestDLQFragmentsRequireEveryAcknowledgment(t *testing.T) {
	for _, tt := range []struct {
		name string
		ack  error
	}{{name: "all confirmed"}, {name: "last rejected", ack: kerr.NotEnoughReplicas}} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)

			const repeatedHeader = "test-tag"
			original := &kgo.Record{
				Topic: commandsTopic, Partition: 2, Offset: 18,
				Key: []byte{0, 0xff}, Value: bytes.Repeat([]byte{'{'}, dlqFragmentSize+1),
				Headers: []kgo.RecordHeader{{Key: repeatedHeader, Value: []byte{0xff}}, {Key: repeatedHeader, Value: []byte("second")}},
			}
			call := f.client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).Do(
				func(_ context.Context, dlq *kgo.Record, ack func(*kgo.Record, error)) {
					checkDLQ(t, dlq, original, "invalid_command")
					ack(dlq, kerr.MessageTooLarge)
				})

			var payload bytes.Buffer

			for index := range 2 {
				call = f.client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).After(call).Do(
					func(_ context.Context, dlq *kgo.Record, ack func(*kgo.Record, error)) {
						if dlq.Topic != dlqTopic || string(dlq.Key) != commandsTopic+"/2/18" || len(dlq.Value) > dlqFragmentSize {
							t.Errorf("unexpected DLQ fragment destination or size at index %d", index)
						}

						info := map[string]string{}
						for _, header := range dlq.Headers {
							info[header.Key] = string(header.Value)
						}
						if info["dlq.reason"] != "invalid_command" || info["dlq.fragment_index"] != strconv.Itoa(index) || info["dlq.fragment_count"] != "2" {
							t.Errorf("unexpected DLQ fragment headers: %v", info)
						}
						payload.Write(dlq.Value)
						if index == 1 {
							ack(dlq, tt.ack)
							return
						}
						ack(dlq, nil)
					})
			}
			if tt.ack == nil {
				f.client.EXPECT().CommitRecords(gomock.Any(), original).After(call).Return(nil)
			}
			if err := f.consumer.consume(t.Context(), original); !errors.Is(err, tt.ack) {
				t.Fatalf("consume error = %v, want %v", err, tt.ack)
			}

			var restored dlqOriginal
			if err := json.Unmarshal(payload.Bytes(), &restored); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(restored.Key, original.Key) || !bytes.Equal(restored.Value, original.Value) || len(restored.Headers) != len(original.Headers) {
				t.Fatal("fragments did not preserve the original key, body and headers")
			}

			for i, header := range original.Headers {
				if string(restored.Headers[i].Key) != header.Key || !bytes.Equal(restored.Headers[i].Value, header.Value) {
					t.Errorf("fragment archive changed header %d", i)
				}
			}
		})
	}
}

func checkDLQ(t *testing.T, dlq, original *kgo.Record, reason string) {
	t.Helper()
	if dlq.Topic != dlqTopic || !bytes.Equal(dlq.Key, original.Key) || !bytes.Equal(dlq.Value, original.Value) ||
		len(dlq.Headers) != len(original.Headers)+6 || len(original.Headers) > 0 && !reflect.DeepEqual(dlq.Headers[:len(original.Headers)], original.Headers) {
		t.Errorf("DLQ copy = %+v, original = %+v", dlq, original)
		return
	}

	info := map[string]string{}
	for _, header := range dlq.Headers[len(original.Headers):] {
		info[header.Key] = string(header.Value)
	}
	if info["dlq.reason"] != reason || info["dlq.error"] == "" || info["dlq.original_topic"] != commandsTopic ||
		info["dlq.original_partition"] != strconv.FormatInt(int64(original.Partition), 10) ||
		info["dlq.original_offset"] != strconv.FormatInt(original.Offset, 10) {
		t.Errorf("incorrect DLQ headers: %v", info)
	}
	at := info["dlq.occurred_at"]
	if _, err := time.Parse(time.RFC3339, at); err != nil || !strings.HasSuffix(at, "Z") {
		t.Errorf("incorrect DLQ timestamp: %q", at)
	}
}

func checkResults(t *testing.T, reader *sdkmetric.ManualReader, want map[string]int64) {
	t.Helper()

	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	if len(data.ScopeMetrics) != 1 || len(data.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("unexpected metrics: %v", data.ScopeMetrics)
	}
	item := data.ScopeMetrics[0].Metrics[0]
	points := item.Data.(metricdata.Sum[int64]).DataPoints

	got := make(map[string]int64, len(points))
	for _, point := range points {
		result, _ := point.Attributes.Value("result")
		got[result.AsString()] = point.Value
	}
	if item.Name != "tripgo.commands.consumed" || !reflect.DeepEqual(got, want) {
		t.Fatalf("commands consumed = %v, want %v", got, want)
	}
}

func TestBatchRetriesOnlyPartitionWithUnconfirmedOffset(t *testing.T) {
	for _, test := range []struct {
		name   string
		dlq    bool
		panics bool
	}{
		{name: "commit failed"},
		{name: "DLQ failed", dlq: true},
		{name: "commit panicked", panics: true},
		{name: "DLQ panicked", dlq: true, panics: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			a, b := uuid.New(), uuid.New()
			input := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New()}
			failed := commandRecord(t, a, input, 0, 3)
			failed.LeaderEpoch = 2
			nextID := uuid.New()
			nextInput := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New()}
			next := commandRecord(t, nextID, nextInput, failed.Partition, 4)
			otherInput := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New()}
			other := commandRecord(t, b, otherInput, 1, 0)
			f.client.EXPECT().PollRecords(gomock.Any(), maxPollRecords).Return(recordBatch(failed, next, other))
			parallel := make(chan struct{})
			f.creator.EXPECT().Execute(gomock.Any(), b, otherInput).DoAndReturn(func(context.Context, uuid.UUID, model.CreateTripInput) (bool, error) {
				close(parallel)
				return false, nil
			})
			f.client.EXPECT().CommitRecords(gomock.Any(), other).Return(nil)
			waitForOther := func() {
				select {
				case <-parallel:
				case <-ctx.Done():
					t.Error("second partition was blocked by the first")
				}
			}
			failure := func() error {
				waitForOther()
				if test.panics {
					panic("broker operation panicked")
				}

				return errors.New("broker refused operation")
			}
			if test.dlq {
				failed.Value = []byte("{")
				f.client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
					Do(func(_ context.Context, record *kgo.Record, ack func(*kgo.Record, error)) {
						ack(record, failure())
					})
			} else {
				f.creator.EXPECT().Execute(gomock.Any(), a, input).Return(false, nil)
				f.client.EXPECT().CommitRecords(gomock.Any(), failed).DoAndReturn(func(context.Context, ...*kgo.Record) error {
					return failure()
				})
			}
			paused := map[string][]int32{commandsTopic: {failed.Partition}}
			gomock.InOrder(
				f.client.EXPECT().PauseFetchPartitions(paused),
				f.client.EXPECT().SetOffsets(map[string]map[int32]kgo.EpochOffset{
					commandsTopic: {failed.Partition: {Epoch: failed.LeaderEpoch, Offset: failed.Offset}},
				}),
				f.client.EXPECT().AllowRebalance(),
			)
			retryAt := make(map[partition]time.Time)
			f.consumer.poll(ctx, ctx, retryAt)
			message := "trip command partition paused"
			if test.panics {
				message = "trip command processing panicked"
			}
			if strings.Count(f.logs.String(), "\"level\":\"ERROR\"") != 1 || !strings.Contains(f.logs.String(), message) {
				t.Fatalf("unexpected logs: %s", f.logs)
			}
			key := partition{topic: commandsTopic, id: failed.Partition}
			if len(retryAt) != 1 || retryAt[key].IsZero() {
				t.Fatalf("retry schedule = %v, want only %v", retryAt, key)
			}
			retryAt[key] = time.Now().Add(-time.Second)

			var replay *gomock.Call
			if test.dlq {
				replay = f.client.EXPECT().Produce(gomock.Any(), gomock.Any(), gomock.Any()).
					Do(func(_ context.Context, dlq *kgo.Record, ack func(*kgo.Record, error)) {
						checkDLQ(t, dlq, failed, "invalid_command")
						ack(dlq, nil)
					})
			} else {
				replay = f.creator.EXPECT().Execute(gomock.Any(), a, input).Return(true, nil)
			}
			gomock.InOrder(
				f.client.EXPECT().ResumeFetchPartitions(paused),
				f.client.EXPECT().PollRecords(gomock.Any(), maxPollRecords).Return(recordBatch(failed, next)),
				replay,
				f.client.EXPECT().CommitRecords(gomock.Any(), failed).Return(nil),
				f.creator.EXPECT().Execute(gomock.Any(), nextID, nextInput).Return(false, nil),
				f.client.EXPECT().CommitRecords(gomock.Any(), next).Return(nil),
				f.client.EXPECT().AllowRebalance(),
			)
			f.consumer.poll(ctx, ctx, retryAt)
			if len(retryAt) != 0 {
				t.Fatalf("recovered partition still scheduled: %v", retryAt)
			}
		})
	}
}

func TestShutdownDrainsOnlyActiveCommand(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pollCtx, stopReading := context.WithCancel(ctx)
	defer stopReading()
	id := uuid.New()
	input := model.CreateTripInput{UserID: uuid.New(), DriverID: uuid.New()}
	active := commandRecord(t, id, input, 0, 1)
	next := commandRecord(t, uuid.New(), input, 0, 2)
	entered, release := make(chan context.Context, 1), make(chan struct{})
	f.client.EXPECT().PollRecords(gomock.Any(), maxPollRecords).Return(recordBatch(active, next))
	f.creator.EXPECT().Execute(gomock.Any(), id, input).DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ model.CreateTripInput) (bool, error) {
		entered <- ctx

		select {
		case <-release:
			return false, ctx.Err()
		case <-ctx.Done():
			return false, ctx.Err()
		}
	})
	f.client.EXPECT().CommitRecords(gomock.Any(), active).Return(nil)
	f.client.EXPECT().AllowRebalance()
	stop := f.consumer.Start(pollCtx)

	var workCtx context.Context
	select {
	case workCtx = <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopReading()
	live := workCtx.Err() == nil
	close(release)
	stop(ctx)
	if !live {
		t.Fatal("shutdown canceled a command that still had time to finish")
	}
}
