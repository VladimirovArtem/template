package config

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"time"
)

type Retry struct {
	MaxAttempts        int
	Initial, Max       time.Duration
	Multiplier, Jitter float64
}

type PushLimits struct {
	RPS, Burst          int
	Failures, Successes int
	OpenTimeout         time.Duration
}

type Outbox struct {
	PollInterval time.Duration
	BatchSize    int
}

func (cfg *Config) loadResilience() error {
	for _, item := range []struct {
		name string
		dst  *int
	}{
		{"PUSH_RETRY_MAX_ATTEMPTS", &cfg.Retry.MaxAttempts},
		{"PUSH_RATE_LIMIT_RPS", &cfg.PushLimits.RPS},
		{"PUSH_RATE_LIMIT_BURST", &cfg.PushLimits.Burst},
		{"PUSH_BREAKER_FAILURE_THRESHOLD", &cfg.PushLimits.Failures},
		{"PUSH_BREAKER_SUCCESS_THRESHOLD", &cfg.PushLimits.Successes},
		{"OUTBOX_BATCH_SIZE", &cfg.Outbox.BatchSize},
	} {
		v, err := strconv.ParseInt(os.Getenv(item.name), 10, 32)
		if err != nil || v <= 0 {
			return fmt.Errorf("%s: required positive integer", item.name)
		}
		*item.dst = int(v)
	}
	for _, item := range []struct {
		name string
		dst  *time.Duration
	}{
		{"PUSH_BACKOFF_INITIAL", &cfg.Retry.Initial},
		{"PUSH_BACKOFF_MAX", &cfg.Retry.Max},
		{"PUSH_BREAKER_OPEN_TIMEOUT", &cfg.PushLimits.OpenTimeout},
		{"OUTBOX_POLL_INTERVAL", &cfg.Outbox.PollInterval},
	} {
		d, err := time.ParseDuration(os.Getenv(item.name))
		if err != nil || d <= 0 {
			return fmt.Errorf("%s: required positive duration", item.name)
		}
		*item.dst = d
	}
	if cfg.Retry.Initial > cfg.Retry.Max {
		return fmt.Errorf("PUSH_BACKOFF_MAX: must be at least PUSH_BACKOFF_INITIAL")
	}
	mult, err := strconv.ParseFloat(os.Getenv("PUSH_BACKOFF_MULTIPLIER"), 64)
	if err != nil || math.IsNaN(mult) || math.IsInf(mult, 0) || mult <= 1 {
		return fmt.Errorf("PUSH_BACKOFF_MULTIPLIER: required finite number greater than 1")
	}
	jitter, err := strconv.ParseFloat(os.Getenv("PUSH_BACKOFF_JITTER"), 64)
	if err != nil || math.IsNaN(jitter) || jitter < 0 || jitter > 1 {
		return fmt.Errorf("PUSH_BACKOFF_JITTER: required fraction in [0,1]")
	}
	cfg.Retry.Multiplier, cfg.Retry.Jitter = mult, jitter
	if cfg.Kafka.PublishTimeout > time.Duration(math.MaxInt64)-cfg.QueryTimeout {
		return fmt.Errorf("BROKER_PUBLISH_TIMEOUT: outbox transaction budget overflows")
	}
	return nil
}
