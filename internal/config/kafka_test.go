package config

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLoadKafka(t *testing.T) {
	const brokersKey, topicKey, timeoutKey = "BROKER_BROKERS", "TRIP_EVENTS_TOPIC", "BROKER_PUBLISH_TIMEOUT"
	for _, tt := range []struct{ name, key, value string }{
		{name: "valid"},
		{"missing brokers", brokersKey, ""},
		{"empty broker entry", brokersKey, "localhost:9092,"},
		{"bad broker port", brokersKey, "localhost:65536"},
		{"missing topic", topicKey, " "},
		{"missing commands topic", "TRIP_COMMANDS_TOPIC", ""},
		{"missing group", "CONSUMER_GROUP", ""},
		{"same DLQ and commands topic", "TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1"},
		{"zero timeout", timeoutKey, "0s"},
		{"invalid timeout", timeoutKey, "soon"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(brokersKey, "localhost:9092, [::1]:9093")
			t.Setenv(topicKey, "trip.events.v1")
			t.Setenv("TRIP_COMMANDS_TOPIC", "trip.commands.v1")
			t.Setenv("TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1.dlq")
			t.Setenv("CONSUMER_GROUP", "trip-service")
			t.Setenv(timeoutKey, "1s")
			if tt.key != "" {
				t.Setenv(tt.key, tt.value)
			}
			cfg, err := loadKafka()
			if tt.key != "" {
				if err == nil || !strings.Contains(err.Error(), tt.key) {
					t.Fatalf("configuration error = %v, want %s", err, tt.key)
				}
				return
			}
			if err != nil || !slices.Equal(cfg.Brokers, []string{"localhost:9092", "[::1]:9093"}) ||
				cfg.EventsTopic != "trip.events.v1" || cfg.CommandsTopic != "trip.commands.v1" ||
				cfg.DLQTopic != "trip.commands.v1.dlq" || cfg.ConsumerGroup != "trip-service" || cfg.PublishTimeout != time.Second {
				t.Fatalf("Kafka configuration = %+v, error = %v", cfg, err)
			}
		})
	}
}

func TestLoadKafkaPublishBudget(t *testing.T) {
	setConfigTestEnv(t)
	t.Setenv("HTTP_WRITE_TIMEOUT", "10s")
	t.Setenv("DATABASE_QUERY_TIMEOUT", "3s")

	const budget = 7 * time.Second
	for _, tt := range []struct {
		name    string
		timeout time.Duration
		wantErr bool
	}{
		{"below budget", budget - time.Nanosecond, false},
		{"equal to budget", budget, true},
		{"above budget", budget + time.Nanosecond, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("BROKER_PUBLISH_TIMEOUT", tt.timeout.String())
			cfg, err := Load()
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "BROKER_PUBLISH_TIMEOUT: must be less than HTTP_WRITE_TIMEOUT - DATABASE_QUERY_TIMEOUT (7s)") {
					t.Fatalf("configuration error = %v, want publish budget error", err)
				}
				return
			}
			if err != nil || cfg.Kafka.PublishTimeout != tt.timeout {
				t.Fatalf("publish timeout = %s, error = %v", cfg.Kafka.PublishTimeout, err)
			}
		})
	}
}
