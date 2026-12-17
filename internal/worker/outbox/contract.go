//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package outbox
package outbox

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/VladimirovArtem/template/internal/model"
)

type repository interface {
	LockNext(context.Context) (model.OutboxEvent, bool, error)
	Published(context.Context, uuid.UUID) error
	Failed(context.Context, uuid.UUID, string, time.Duration, bool) error
	Pending(context.Context) (int64, float64, error)
}
type txManager interface {
	Do(context.Context, func(context.Context) error) error
}
type publisher interface {
	Publish(context.Context, model.OutboxEvent) error
}
