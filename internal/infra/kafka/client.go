package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/VladimirovArtem/template/internal/logging"
)

func NewClient(brokers []string, group, commandsTopic, dlqTopic string) (*kgo.Client, error) {
	resumeRevoked := func(_ context.Context, client *kgo.Client, partitions map[string][]int32) {
		client.ResumeFetchPartitions(partitions)
	}
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.ProducerBatchMaxBytesFn(func(topic string) int32 {
			if topic == dlqTopic {
				return 2 << 20 // Allow additional DLQ headers before compression.
			}
			return 1_000_012 // franz-go's default cap for other topics.
		}),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(commandsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(resumeRevoked),
		kgo.OnPartitionsLost(resumeRevoked),
	)
}

// LeaveGroup lets cleanup continue if the Kafka client panics while leaving.
func LeaveGroup(ctx context.Context, leave func(context.Context) error) (err error) {
	defer func() {
		if recover() != nil {
			err = logging.ErrPanic
		}
	}()
	return leave(ctx)
}

func Produce(ctx context.Context, client recordProducer, record *kgo.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// A delivery callback can arrive after the caller's deadline.
	result := make(chan error, 1)
	client.Produce(ctx, record, func(_ *kgo.Record, err error) { result <- err })
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
