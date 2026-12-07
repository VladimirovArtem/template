package grpcserver

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestToStatusUsesRPCContext(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, release := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer release()

	for _, tt := range []struct {
		ctx  context.Context
		err  error
		want codes.Code
	}{
		{ctx: canceled, err: context.DeadlineExceeded, want: codes.Canceled},
		{ctx: expired, err: context.Canceled, want: codes.DeadlineExceeded},
	} {
		if got := status.Code(toStatus(tt.ctx, tt.err)); got != tt.want {
			t.Errorf("RPC context error %v gives %s, want %s", tt.ctx.Err(), got, tt.want)
		}
	}
}
