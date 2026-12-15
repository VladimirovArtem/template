//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package tripcommands

package tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/VladimirovArtem/template/internal/model"
)

type tripCreator interface {
	Execute(context.Context, uuid.UUID, model.CreateTripInput) (bool, error)
}

type client interface {
	PollRecords(context.Context, int) kgo.Fetches
	AllowRebalance()
	LeaveGroupContext(context.Context) error
	CommitRecords(context.Context, ...*kgo.Record) error
	PauseFetchPartitions(map[string][]int32) map[string][]int32
	ResumeFetchPartitions(map[string][]int32)
	SetOffsets(map[string]map[int32]kgo.EpochOffset)
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
}
