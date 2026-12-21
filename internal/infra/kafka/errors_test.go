package kafka_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/VladimirovArtem/template/internal/infra/kafka"
)

func TestTemporaryDialErrors(t *testing.T) {
	for _, cause := range []error{
		syscall.ECONNREFUSED, syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.ENETDOWN,
		syscall.EHOSTDOWN, syscall.EADDRNOTAVAIL, syscall.ENOBUFS, syscall.EMFILE, syscall.ENFILE,
	} {
		dial := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", cause)}
		if !kafka.Temporary(cause) || !kafka.Temporary(fmt.Errorf("produce: %w", dial)) || kafka.PermanentDeliveryError(dial) {
			t.Errorf("expected a retry for %v", cause)
		}
	}

	for _, cause := range []error{context.Canceled, kerr.MessageTooLarge, kerr.TopicAuthorizationFailed} {
		if kafka.Temporary(cause) {
			t.Errorf("unexpected retry for %v", cause)
		}
	}
}

func TestPermanentDeliveryError(t *testing.T) {
	for _, cause := range []error{
		kerr.MessageTooLarge, kerr.RecordListTooLarge, kerr.InvalidRecord, kerr.InvalidTopicException,
		kerr.UnsupportedForMessageFormat, kerr.TopicAuthorizationFailed, kerr.ClusterAuthorizationFailed,
	} {
		if !kafka.PermanentDeliveryError(fmt.Errorf("broker: %w", cause)) {
			t.Errorf("expected permanent error for %v", cause)
		}
	}
}
