package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"time"
)

const maxPositionWorkers = 128

type Positions struct {
	CheckInterval  time.Duration
	StaleAfter     time.Duration
	RequestTimeout time.Duration
	Workers        int
	QueueSize      int
	ScanBatchSize  int
	PushGRPCAddr   string
}

func loadPositions() (Positions, error) {
	var cfg Positions
	for _, setting := range []struct {
		name string
		dest *time.Duration
	}{
		{"POSITION_CHECK_INTERVAL", &cfg.CheckInterval}, {"POSITION_STALE_AFTER", &cfg.StaleAfter}, {"PUSH_REQUEST_TIMEOUT", &cfg.RequestTimeout},
	} {
		value, err := time.ParseDuration(os.Getenv(setting.name))
		if err != nil || value <= 0 {
			return cfg, fmt.Errorf("%s: required positive Go duration", setting.name)
		}
		*setting.dest = value
	}
	if cfg.StaleAfter%time.Microsecond != 0 {
		return cfg, fmt.Errorf("POSITION_STALE_AFTER: must be a whole number of microseconds")
	}
	workers, err := strconv.Atoi(os.Getenv("POSITION_WORKERS"))
	if err != nil || workers < 1 || workers > maxPositionWorkers {
		return cfg, fmt.Errorf("POSITION_WORKERS: required integer in 1..%d", maxPositionWorkers)
	}
	cfg.Workers = workers
	for _, setting := range []struct {
		name string
		dest *int
	}{
		{"POSITION_QUEUE_SIZE", &cfg.QueueSize}, {"POSITION_SCAN_BATCH_SIZE", &cfg.ScanBatchSize},
	} {
		value, err := strconv.Atoi(os.Getenv(setting.name))
		if err != nil || value <= 0 {
			return cfg, fmt.Errorf("%s: required positive integer", setting.name)
		}
		*setting.dest = value
	}
	cfg.PushGRPCAddr = os.Getenv("PUSH_GRPC_ADDR")
	host, port, err := net.SplitHostPort(cfg.PushGRPCAddr)
	if err != nil || host == "" || !validHost(host) || !validPort(port) {
		return cfg, fmt.Errorf("PUSH_GRPC_ADDR: required host:port with a port in 1..65535")
	}
	return cfg, nil
}
