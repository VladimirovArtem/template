package logging

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrPanic       = errors.New("request panic")
	ErrPushOpen    = errors.New("push circuit open")
	ErrPushLimited = errors.New("push rate limit exceeded")
)

func ErrorType(err error) string {
	if err == nil || errors.Is(err, sql.ErrNoRows) {
		return ""
	}
	var postgres interface{ SQLState() string }
	if errors.As(err, &postgres) {
		code := postgres.SQLState()
		if len(code) == 5 {
			return code
		}
		return "postgresql_error"
	}
	if code, ok := grpcErrorCode(err); ok {
		return code.String()
	}
	switch {
	case errors.Is(err, ErrPushOpen):
		return "circuit_open"
	case errors.Is(err, ErrPushLimited):
		return "rate_limited"
	case errors.Is(err, ErrPanic):
		return "panic"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, io.EOF):
		return "unexpected_eof"
	}
	var network net.Error
	if errors.As(err, &network) {
		return "connection_error"
	}
	return "unexpected_error"
}

func ErrorAttrs(err error) []slog.Attr {
	kind := ErrorType(err)
	attrs := []slog.Attr{slog.String("error.type", kind)}
	var postgres interface{ SQLState() string }
	if errors.As(err, &postgres) {
		return append(attrs, slog.String("cause", "PostgreSQL rejected the operation"), slog.String("sqlstate", kind))
	}
	if code, ok := grpcErrorCode(err); ok {
		attrs = append(attrs, slog.Int("rpc.grpc.status_code", int(code)))
	}
	return append(attrs, slog.String("cause", SafeError{Cause: err}.Error()))
}

func grpcErrorCode(err error) (codes.Code, bool) {
	var rpc interface{ GRPCStatus() *status.Status }
	if errors.As(err, &rpc) {
		if st := rpc.GRPCStatus(); st != nil {
			return st.Code(), true
		}
	}
	return codes.OK, false
}

type SafeError struct {
	Cause error
}

func (e SafeError) Error() string {
	if code, ok := grpcErrorCode(e.Cause); ok {
		return "gRPC operation failed: " + code.String()
	}
	switch ErrorType(e.Cause) {
	case "deadline_exceeded":
		return "operation timed out"
	case "canceled":
		return "operation canceled"
	case "connection_error":
		return "connection failed"
	case "unexpected_eof":
		return "connection closed unexpectedly"
	case "circuit_open":
		return ErrPushOpen.Error()
	case "rate_limited":
		return ErrPushLimited.Error()
	case "panic":
		return "request panicked"
	case "unexpected_error":
		return "unexpected operation failure"
	default:
		return "PostgreSQL error, SQLSTATE " + ErrorType(e.Cause)
	}
}

func (e SafeError) Unwrap() error { return e.Cause }
