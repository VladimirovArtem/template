//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package container

package container

import "context"

type commandConsumer interface {
	Start(context.Context) (func(context.Context), <-chan error)
}

type positionWorker interface {
	Start(context.Context) error
	Shutdown(context.Context) error
	Abort()
	Done() <-chan struct{}
}

type telemetryShutdown interface {
	Shutdown(context.Context) error
}

type pushClient interface {
	Close() error
}

type kafkaClient interface {
	LeaveGroupContext(context.Context) error
	Close()
}

type databasePool interface {
	Close()
}
