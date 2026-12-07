package config

import (
	"strings"
	"testing"

	"github.com/joho/godotenv"
)

const testDatabaseURL = "postgres://tripgo@localhost:5432/tripgo?sslmode=disable"

func setConfigTestEnv(t *testing.T) {
	t.Helper()
	settings, err := godotenv.Read("../../.env.example")
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range settings {
		t.Setenv(key, value)
	}
	t.Setenv("DATABASE_URL", testDatabaseURL)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")
	t.Setenv("OTEL_BSP_MAX_QUEUE_SIZE", "")
	t.Setenv("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "")
	t.Setenv("PUSH_GRPC_ADDR", "localhost:9095")
	t.Setenv("BROKER_BROKERS", "localhost:9092")
}

func TestLoadRejectsNonPositivePoolHealthPeriod(t *testing.T) {
	setConfigTestEnv(t)
	for _, value := range []string{"0s", "-1s", "15s"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("DATABASE_URL", testDatabaseURL+"&pool_health_check_period="+value)
			cfg, err := Load()
			if value == "15s" {
				if err != nil || cfg.Pool.HealthCheckPeriod.String() != value {
					t.Fatalf("Load() did not preserve pool_health_check_period %s: %v", value, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "pool_health_check_period must be positive") {
				t.Fatalf("Load() error = %v, want invalid health-check period", err)
			}
		})
	}
}

func TestLoadTracingBufferLimits(t *testing.T) {
	setConfigTestEnv(t)
	for _, name := range []string{"OTEL_BSP_MAX_QUEUE_SIZE", "OTEL_BSP_MAX_EXPORT_BATCH_SIZE"} {
		t.Run(name, func(t *testing.T) {
			for _, value := range []string{"", "1", "65536", "-1", "0", "65537", "huge"} {
				t.Run(value, func(t *testing.T) {
					t.Setenv(name, value)
					_, err := Load()
					if value == "" || value == "1" || value == "65536" {
						if err != nil {
							t.Fatal(err)
						}
						return
					}
					if err == nil || !strings.Contains(err.Error(), name+": required integer in 1..65536") {
						t.Fatalf("Load() error = %v, want %s range error", err, name)
					}
				})
			}
		})
	}
}

func TestLoadPoolLimits(t *testing.T) {
	setConfigTestEnv(t)
	const workers, maxConns, minConns, databaseURL = "POSITION_WORKERS", "DATABASE_MAX_CONNS", "DATABASE_MIN_CONNS", "DATABASE_URL"
	const idleLimitError = "pool_min_idle_conns must be in 0..10"
	type sizes struct {
		workers                  int
		maxConns, minConns, idle int32
	}
	for _, tt := range []struct {
		name    string
		env     map[string]string
		want    sizes
		wantErr string
	}{
		{name: "defaults", want: sizes{4, 10, 2, 0}},
		{name: "lower limits", env: map[string]string{workers: "1", maxConns: "1", minConns: "0"}, want: sizes{1, 1, 0, 0}},
		{name: "upper limits", env: map[string]string{
			workers: "128", maxConns: "64", minConns: "64",
			databaseURL: testDatabaseURL + "&pool_min_idle_conns=64",
		}, want: sizes{128, 64, 64, 64}},
		{name: "workers too large", env: map[string]string{workers: "129"}, wantErr: workers + ": required integer in 1..128"},
		{name: "max connections too large", env: map[string]string{maxConns: "65"}, wantErr: maxConns + ": required integer in 1..64"},
		{name: "min connections too large", env: map[string]string{minConns: "65"}, wantErr: minConns + ": required integer in 0..64"},
		{name: "min above max", env: map[string]string{minConns: "11"}, wantErr: minConns + ": must not exceed DATABASE_MAX_CONNS"},
		{
			name: "idle above effective max", env: map[string]string{databaseURL: testDatabaseURL + "&pool_max_conns=64&pool_min_idle_conns=11"},
			wantErr: idleLimitError,
		},
		{
			name: "huge idle target", env: map[string]string{databaseURL: testDatabaseURL + "&pool_min_idle_conns=2147483647"},
			wantErr: idleLimitError,
		},
		{
			name: "negative idle target", env: map[string]string{databaseURL: testDatabaseURL + "&pool_min_idle_conns=-1"},
			wantErr: idleLimitError,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			cfg, err := Load()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Load() error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got := sizes{cfg.Positions.Workers, cfg.Pool.MaxConns, cfg.Pool.MinConns, cfg.Pool.MinIdleConns}
			if got.workers != tt.want.workers || got.maxConns != tt.want.maxConns || got.minConns != tt.want.minConns || got.idle != tt.want.idle {
				t.Fatalf("pool sizes = %+v, want %+v", got, tt.want)
			}
		})
	}
}
