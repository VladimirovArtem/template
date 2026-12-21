package config

import (
	"fmt"
	"net"
	"os"
	"strings"
	"time"
)

type Kafka struct {
	Brokers        []string
	EventsTopic    string
	CommandsTopic  string
	DLQTopic       string
	ConsumerGroup  string
	PublishTimeout time.Duration
}

func loadKafka() (Kafka, error) {
	var cfg Kafka
	brokers := strings.Split(os.Getenv("BROKER_BROKERS"), ",")
	for i, entry := range brokers {
		addr := strings.TrimSpace(entry)
		host, port, err := net.SplitHostPort(addr)
		if err != nil || host == "" || !validHost(host) || !validPort(port) {
			return cfg, fmt.Errorf("BROKER_BROKERS: required comma-separated host:port addresses")
		}
		brokers[i] = addr
	}
	for _, field := range []struct {
		name  string
		value *string
	}{
		{"TRIP_EVENTS_TOPIC", &cfg.EventsTopic},
		{"TRIP_COMMANDS_TOPIC", &cfg.CommandsTopic},
		{"TRIP_COMMANDS_DLQ_TOPIC", &cfg.DLQTopic},
		{"CONSUMER_GROUP", &cfg.ConsumerGroup},
	} {
		*field.value = strings.TrimSpace(os.Getenv(field.name))
		if *field.value == "" {
			return cfg, fmt.Errorf("%s: required", field.name)
		}
	}
	if cfg.CommandsTopic == cfg.DLQTopic {
		return cfg, fmt.Errorf("TRIP_COMMANDS_DLQ_TOPIC: must differ from TRIP_COMMANDS_TOPIC")
	}
	if cfg.EventsTopic == cfg.CommandsTopic || cfg.EventsTopic == cfg.DLQTopic {
		return cfg, fmt.Errorf("TRIP_EVENTS_TOPIC: must differ from TRIP_COMMANDS_TOPIC and TRIP_COMMANDS_DLQ_TOPIC")
	}
	timeout, err := time.ParseDuration(os.Getenv("BROKER_PUBLISH_TIMEOUT"))
	if err != nil || timeout <= 0 {
		return cfg, fmt.Errorf("BROKER_PUBLISH_TIMEOUT: required positive Go duration")
	}
	cfg.PublishTimeout = timeout
	cfg.Brokers = brokers
	return cfg, nil
}
