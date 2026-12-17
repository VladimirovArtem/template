package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/VladimirovArtem/template/internal/infra/kafka"
	"github.com/VladimirovArtem/template/internal/infra/retry"
)

const dlqFragmentSize = 128 << 10

type dlqOriginal struct {
	Key     []byte      `json:"key"`
	Value   []byte      `json:"value"`
	Headers []dlqHeader `json:"headers"`
}

type dlqHeader struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

func (c *Consumer) sendDLQ(ctx context.Context, record *kgo.Record, reason, detail string) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	metadata := []kgo.RecordHeader{
		{Key: "dlq.reason", Value: []byte(reason)},
		{Key: "dlq.error", Value: []byte(detail)},
		{Key: "dlq.original_topic", Value: []byte(record.Topic)},
		{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(record.Partition), 10))},
		{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	}
	headers := slices.Concat(record.Headers, metadata)
	err := c.publishDLQRecord(ctx, &kgo.Record{Topic: c.dlqTopic, Key: record.Key, Value: record.Value, Headers: headers})
	if !errors.Is(err, kerr.MessageTooLarge) {
		return err
	}

	return c.sendDLQFragments(ctx, record, metadata)
}

func (c *Consumer) sendDLQFragments(ctx context.Context, record *kgo.Record, metadata []kgo.RecordHeader) error {
	// Fragment the complete original record so even oversized keys or headers are preserved.
	original := dlqOriginal{Key: record.Key, Value: record.Value, Headers: make([]dlqHeader, 0, len(record.Headers))}
	for _, header := range record.Headers {
		original.Headers = append(original.Headers, dlqHeader{Key: []byte(header.Key), Value: header.Value})
	}
	payload, err := json.Marshal(original)
	if err != nil {
		return fmt.Errorf("encode original record for DLQ: %w", err)
	}
	key := []byte(fmt.Sprintf("%s/%d/%d", record.Topic, record.Partition, record.Offset))
	count := []byte(strconv.Itoa((len(payload)-1)/dlqFragmentSize + 1))

	index := 0
	for part := range slices.Chunk(payload, dlqFragmentSize) {
		headers := slices.Concat(metadata, []kgo.RecordHeader{
			{Key: "dlq.fragment_index", Value: []byte(strconv.Itoa(index))},
			{Key: "dlq.fragment_count", Value: count},
		})
		fragment := &kgo.Record{Topic: c.dlqTopic, Key: key, Value: part, Headers: headers}
		if err := c.publishDLQRecord(ctx, fragment); err != nil {
			return fmt.Errorf("publish DLQ fragment %d: %w", index, err)
		}
		index++
	}

	return nil
}

func (c *Consumer) publishDLQRecord(ctx context.Context, record *kgo.Record) error {
	return c.retries.Do(ctx, retry.DLQ, kafka.Temporary, func(ctx context.Context) error {
		attempt := *record
		return kafka.Produce(ctx, c.client, &attempt)
	})
}
