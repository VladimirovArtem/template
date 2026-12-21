package config

import (
	"strings"
	"testing"
)

func TestResilienceSettings(t *testing.T) {
	setConfigTestEnv(t)
	const multiplierKey, jitterKey = "PUSH_BACKOFF_MULTIPLIER", "PUSH_BACKOFF_JITTER"
	for _, tt := range []struct{ key, value string }{
		{"PUSH_RETRY_MAX_ATTEMPTS", "0"},
		{"PUSH_BACKOFF_INITIAL", "0s"},
		{"PUSH_BACKOFF_MAX", "99ms"},
		{multiplierKey, "NaN"},
		{multiplierKey, "Inf"},
		{multiplierKey, "1"},
		{jitterKey, "NaN"},
		{jitterKey, "1.1"},
		{jitterKey, "-0.1"},
		{"PUSH_RATE_LIMIT_RPS", "-1"},
		{"PUSH_RATE_LIMIT_BURST", "0"},
		{"PUSH_BREAKER_FAILURE_THRESHOLD", "0"},
		{"PUSH_BREAKER_SUCCESS_THRESHOLD", "0"},
		{"PUSH_BREAKER_OPEN_TIMEOUT", "-2s"},
		{"OUTBOX_POLL_INTERVAL", "0s"},
		{"OUTBOX_BATCH_SIZE", ""},
		{"BROKER_PUBLISH_TIMEOUT", "9223372036854775807ns"},
	} {
		t.Run(tt.key+tt.value, func(t *testing.T) {
			t.Setenv(tt.key, tt.value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), tt.key) {
				t.Fatalf("Load() error = %v", err)
			}
		})
	}
}
