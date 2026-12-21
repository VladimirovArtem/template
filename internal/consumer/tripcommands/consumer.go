package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/VladimirovArtem/template/internal/infra/kafka"
	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/logging"
)

const (
	maxPollRecords      = 16
	partitionRetryDelay = 250 * time.Millisecond
)

type Consumer struct {
	retries  *retry.Policy
	client   client
	creator  tripCreator
	dlqTopic string
	timeout  time.Duration
	logger   *slog.Logger
	tracer   trace.Tracer
	consumed metric.Int64Counter
}

func New(client client, creator tripCreator, dlqTopic string, timeout time.Duration, logger *slog.Logger,
	traces trace.TracerProvider, meters metric.MeterProvider, retries *retry.Policy,
) (*Consumer, error) {
	const scope = "tripgo/tripcommands"
	consumed, err := meters.Meter(scope).Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, fmt.Errorf("create commands consumed counter: %w", err)
	}

	return &Consumer{
		retries: retries, client: client, creator: creator, dlqTopic: dlqTopic, timeout: timeout,
		logger: logger, tracer: traces.Tracer(scope), consumed: consumed,
	}, nil
}

// Start reports unexpected termination. The stop function drains active commands.
func (c *Consumer) Start(ctx context.Context) (func(context.Context), <-chan error) {
	pollCtx, stopPolling := context.WithCancel(ctx)
	workCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	failures := make(chan error, 1)
	go func() {
		defer close(done)
		defer stopPolling()
		defer abort()
		defer c.recoverPolling(workCtx, failures)

		retryAt := make(map[partition]time.Time)
		for pollCtx.Err() == nil && c.poll(pollCtx, workCtx, retryAt) {
		}
		if pollCtx.Err() == nil {
			failures <- kgo.ErrClientClosed
		}
	}()

	return func(shutdownCtx context.Context) {
		stopPolling()
		force := context.AfterFunc(shutdownCtx, abort)
		defer force()
		<-done
	}, failures
}

func (c *Consumer) recoverPolling(ctx context.Context, failures chan<- error) {
	if recover() == nil {
		return
	}

	failures <- logging.ErrPanic
	attrs := append(logging.ErrorAttrs(logging.ErrPanic), slog.String("stack", string(debug.Stack())))
	c.logger.LogAttrs(ctx, slog.LevelError, "Kafka consumer stopped after panic", attrs...)
	leaveCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if err := kafka.LeaveGroup(leaveCtx, c.client.LeaveGroupContext); err != nil {
		c.logger.LogAttrs(ctx, slog.LevelWarn, "leave Kafka group after panic failed", logging.ErrorAttrs(err)...)
	}
}

type partition struct {
	topic string
	id    int32
}

func (c *Consumer) poll(pollCtx, workCtx context.Context, retryAt map[partition]time.Time) bool {
	defer c.client.AllowRebalance()
	fetchCtx := pollCtx
	if nextRetry := c.resumeDue(retryAt, time.Now()); !nextRetry.IsZero() {
		var cancel context.CancelFunc
		fetchCtx, cancel = context.WithDeadline(pollCtx, nextRetry)
		defer cancel()
	}
	fetches := c.client.PollRecords(fetchCtx, maxPollRecords)
	if pollCtx.Err() != nil || fetches.IsClientClosed() {
		return false
	}
	// A scheduled retry wakes an idle poll even if every partition is paused.
	if fetches.Empty() && errors.Is(fetches.Err0(), context.DeadlineExceeded) {
		return true
	}

	for _, failure := range fetches.Errors() {
		attrs := append(logging.ErrorAttrs(failure.Err), slog.String("topic", failure.Topic), slog.Int("partition", int(failure.Partition)))
		c.logger.LogAttrs(pollCtx, slog.LevelWarn, "fetch trip commands failed", attrs...)
	}
	batch := make(map[partition][]*kgo.Record)
	fetches.EachRecord(func(record *kgo.Record) {
		key := partition{topic: record.Topic, id: record.Partition}
		batch[key] = append(batch[key], record)
	})
	failed := make(chan *kgo.Record, len(batch))

	var workers sync.WaitGroup
	for _, records := range batch {
		workers.Go(func() {
			for _, record := range records {
				if pollCtx.Err() != nil {
					return
				}
				if err := c.consume(workCtx, record); err != nil {
					failed <- record
					return
				}
			}
		})
	}
	workers.Wait()
	close(failed)
	if pollCtx.Err() == nil && len(failed) != 0 {
		c.rewind(failed, retryAt)
	}

	return true
}

func (c *Consumer) rewind(failed <-chan *kgo.Record, retryAt map[partition]time.Time) {
	paused := make(map[string][]int32)
	offsets := make(map[string]map[int32]kgo.EpochOffset)

	for record := range failed {
		paused[record.Topic] = append(paused[record.Topic], record.Partition)
		if offsets[record.Topic] == nil {
			offsets[record.Topic] = make(map[int32]kgo.EpochOffset)
		}
		offsets[record.Topic][record.Partition] = kgo.EpochOffset{Epoch: record.LeaderEpoch, Offset: record.Offset}
	}
	c.client.PauseFetchPartitions(paused)
	// Reset buffered fetches while the poll still holds the partition assignment.
	c.client.SetOffsets(offsets)
	retry := time.Now().Add(partitionRetryDelay)

	for topic, partitions := range paused {
		for _, id := range partitions {
			retryAt[partition{topic: topic, id: id}] = retry
		}
	}
}

func (c *Consumer) resumeDue(retryAt map[partition]time.Time, now time.Time) time.Time {
	var next time.Time
	resume := make(map[string][]int32)

	for key, deadline := range retryAt {
		if !deadline.After(now) {
			resume[key.topic] = append(resume[key.topic], key.id)
			delete(retryAt, key)
		} else if next.IsZero() || deadline.Before(next) {
			next = deadline
		}
	}
	if len(resume) != 0 {
		c.client.ResumeFetchPartitions(resume)
	}

	return next
}
