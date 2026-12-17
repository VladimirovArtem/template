package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/VladimirovArtem/template/internal/config"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fixture struct {
	worker *Worker
	repo   *Mockrepository
	sender *Mockpublisher
	reader *sdkmetric.ManualReader
}

func setup(t *testing.T, commitErr error) fixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	f := fixture{repo: NewMockrepository(ctrl), sender: NewMockpublisher(ctrl), reader: sdkmetric.NewManualReader()}
	tx := NewMocktxManager(ctrl)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		if err := fn(ctx); err != nil {
			return err
		}
		return commitErr
	})
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader))
	t.Cleanup(func() {
		if err := meters.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	policy, err := retry.New(config.Retry{MaxAttempts: 3, Initial: 100 * time.Millisecond, Multiplier: 2, Max: 2 * time.Second}, logger, meters)
	if err != nil {
		t.Fatal(err)
	}
	f.worker, err = New(f.repo, tx, f.sender, policy, config.Outbox{PollInterval: time.Second, BatchSize: 10}, logger, meters)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f fixture) checkMetrics(t *testing.T, result string) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := f.reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	var gauge, age bool
	var got string
	for _, scope := range data.ScopeMetrics {
		for _, item := range scope.Metrics {
			switch item.Name {
			case "tripgo.outbox.pending":
				gauge = item.Data.(metricdata.Gauge[int64]).DataPoints[0].Value == 1
			case "tripgo.outbox.age":
				age = item.Data.(metricdata.Histogram[float64]).DataPoints[0].Sum == 4
			case "tripgo.outbox.published":
				points := item.Data.(metricdata.Sum[int64]).DataPoints
				if len(points) != 1 || points[0].Value != 1 {
					t.Fatal("unexpected publish count")
				}
				value, _ := points[0].Attributes.Value("result")
				got = value.AsString()
			}
		}
	}
	if !gauge || !age || got != result {
		t.Fatalf("pending=%t age=%t result=%q want %q", gauge, age, got, result)
	}
}

func TestDelivery(t *testing.T) {
	const failed = "error"
	for _, test := range []struct {
		name         string
		attempts     int
		send, commit error
		delay        time.Duration
		permanent    bool
		result       string
	}{
		{name: "ack", result: "ok"},
		{name: "uncommitted ack", commit: io.ErrClosedPipe},
		{name: "first failure", send: kerr.NotEnoughReplicas, delay: 100 * time.Millisecond, result: failed},
		{name: "second failure", attempts: 1, send: context.DeadlineExceeded, delay: 200 * time.Millisecond, result: failed},
		{name: "third failure", attempts: 2, send: kerr.RequestTimedOut, delay: 400 * time.Millisecond, result: failed},
		{name: "fourth failure", attempts: 3, send: io.EOF, delay: 800 * time.Millisecond, result: failed},
		{name: "capped", attempts: 50, send: io.EOF, delay: 2 * time.Second, result: failed},
		{name: "permanent", send: kerr.MessageTooLarge, permanent: true, result: failed},
		{name: "unclassified failure", send: errors.New("unknown transport error"), delay: 100 * time.Millisecond, result: failed},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := setup(t, test.commit)
			e := model.OutboxEvent{ID: uuid.New(), Attempts: test.attempts}
			f.repo.EXPECT().Pending(t.Context()).Return(int64(1), 4.0, nil)
			f.worker.measure(t.Context())
			f.repo.EXPECT().LockNext(t.Context()).Return(e, true, nil)
			if test.commit == nil {
				f.repo.EXPECT().LockNext(t.Context()).Return(model.OutboxEvent{}, false, nil)
			}
			call := f.sender.EXPECT().Publish(t.Context(), e).Return(test.send)
			if test.send == nil {
				f.repo.EXPECT().Published(t.Context(), e.ID).After(call).Return(nil)
			} else {
				f.repo.EXPECT().Failed(t.Context(), e.ID, gomock.Not(""), test.delay, test.permanent).After(call).Return(nil)
			}
			f.worker.Poll(t.Context())
			f.checkMetrics(t, test.result)
		})
	}
}

func TestPollReschedulesPanicAndContinuesWithinBatchLimit(t *testing.T) {
	f := setup(t, nil)
	f.worker.cfg.BatchSize = 2
	one, two := model.OutboxEvent{ID: uuid.New()}, model.OutboxEvent{ID: uuid.New()}
	gomock.InOrder(
		f.repo.EXPECT().LockNext(t.Context()).Return(one, true, nil),
		f.sender.EXPECT().Publish(t.Context(), one).Do(func(context.Context, model.OutboxEvent) { panic("broker") }),
		f.repo.EXPECT().Failed(t.Context(), one.ID, "panic", 100*time.Millisecond, false).Return(nil),
		f.repo.EXPECT().LockNext(t.Context()).Return(two, true, nil),
		f.sender.EXPECT().Publish(t.Context(), two).Return(nil),
		f.repo.EXPECT().Published(t.Context(), two.ID).Return(nil),
	)
	f.worker.Poll(t.Context())
}

func TestMetricsContinueDuringBlockedSendAndStopCancelsSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t, nil)
		e := model.OutboxEvent{ID: uuid.New()}
		f.repo.EXPECT().Pending(gomock.Any()).Do(func(context.Context) { panic("db") })
		f.repo.EXPECT().Pending(gomock.Any()).Return(int64(1), 4.0, nil).Times(3)
		f.repo.EXPECT().LockNext(gomock.Any()).Return(e, true, nil)
		started := make(chan struct{})
		f.sender.EXPECT().Publish(gomock.Any(), e).DoAndReturn(func(ctx context.Context, _ model.OutboxEvent) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
		now := time.Now()
		stop := f.worker.Start(t.Context())
		<-started
		<-time.After(3 * time.Second)
		synctest.Wait()
		stop()
		if time.Since(now) != 4*time.Second {
			t.Fatal("wrong polling interval or stop blocked")
		}
		var data metricdata.ResourceMetrics
		if err := f.reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		var samples uint64
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name == "tripgo.outbox.age" {
					samples = m.Data.(metricdata.Histogram[float64]).DataPoints[0].Count
				}
			}
		}
		if samples != 3 {
			t.Fatalf("age samples during blocked publication = %d, want 3", samples)
		}
	})
}
