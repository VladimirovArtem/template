package positions

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/VladimirovArtem/template/internal/model"
)

func TestPoolLogsFailureOnce(t *testing.T) {
	t.Parallel()
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()
			checkPoolFailureLog(t, code)
		})
	}
}

func checkPoolFailureLog(t *testing.T, code codes.Code) {
	t.Helper()
	ctx := poolContext(t)
	pool, gateway := newTestPool(t, 1, 1, testBudget)
	var logs bytes.Buffer
	pool.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	var sent model.PositionRequest
	const privateDetail = "private response payload"
	gateway.EXPECT().RequestPosition(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, input model.PositionRequest) error {
		sent = input
		return fmt.Errorf("send position push: %w", status.Error(code, privateDetail))
	})
	pool.Put(ctx, testTrip(1, time.Now()))
	if err := pool.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pool.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	var failures, starts, stops int
	data := logs.String()
	decoder := json.NewDecoder(strings.NewReader(data))
	for decoder.More() {
		var record struct {
			Message   string `json:"msg"`
			Level     string `json:"level"`
			RequestID string `json:"request_id"`
			TripID    string `json:"trip_id"`
			ErrorType string `json:"error.type"`
			GRPCCode  int    `json:"rpc.grpc.status_code"`
		}
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		switch record.Message {
		case "position workers started":
			starts++
		case "position workers stopped":
			stops++
		case "position request failed":
			failures++
			if record.Level != "WARN" || record.GRPCCode != int(code) || record.ErrorType != code.String() ||
				record.TripID != sent.TripID.String() || record.RequestID != sent.RequestID.String() {
				t.Fatalf("failure log: %+v", record)
			}
		}
	}
	if failures != 1 || starts != 1 || stops != 1 || strings.Contains(data, privateDetail) {
		t.Fatalf("log counts: failures=%d starts=%d stops=%d", failures, starts, stops)
	}
}
