package retry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type HTTPError struct {
	Status     int
	RetryAfter string
}

func (e HTTPError) Error() string   { return fmt.Sprintf("HTTP status %d", e.Status) }
func (e HTTPError) HTTPStatus() int { return e.Status }
func (e HTTPError) retryAfter() string {
	if e.Status != http.StatusTooManyRequests {
		return ""
	}
	return e.RetryAfter
}

type hint struct {
	error
	value string
}

func (h hint) Unwrap() error      { return h.error }
func (h hint) retryAfter() string { return h.value }
func WithRetryAfter(err error, value string) error {
	if err == nil || value == "" {
		return err
	}
	return hint{err, value}
}

func serverDelay(err error) (time.Duration, bool) {
	var h interface{ retryAfter() string }
	if !errors.As(err, &h) {
		return 0, false
	}
	raw := strings.TrimSpace(h.retryAfter())
	if raw == "" {
		return 0, false
	}
	if strings.Trim(raw, "0123456789") == "" {
		seconds, parseErr := strconv.ParseUint(raw, 10, 64)
		if parseErr != nil || seconds > math.MaxInt64/uint64(time.Second) {
			return time.Duration(math.MaxInt64), true
		}
		return time.Duration(seconds) * time.Second, true
	}
	at, parseErr := http.ParseTime(raw)
	if parseErr != nil {
		return 0, false
	}
	return max(0, time.Until(at)), true
}

func Temporary(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	var status interface{ HTTPStatus() int }
	if errors.As(err, &status) {
		code := status.HTTPStatus()
		return code == http.StatusTooManyRequests || (code >= 500 && code <= 599)
	}
	var network net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ENETUNREACH) || errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETDOWN) || errors.Is(err, syscall.EHOSTDOWN) ||
		errors.Is(err, syscall.ENETRESET) || errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.ENOBUFS) ||
		errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) ||
		(errors.As(err, &network) && network.Timeout())
}
