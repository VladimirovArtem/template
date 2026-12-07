//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package kafka_test

package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type recordProducer interface {
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
}
