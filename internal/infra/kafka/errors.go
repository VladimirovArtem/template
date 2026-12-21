package kafka

import (
	"errors"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/VladimirovArtem/template/internal/infra/retry"
	"github.com/VladimirovArtem/template/internal/logging"
)

func Temporary(err error) bool {
	return kerr.IsRetriable(err) || kgo.IsRetryableBrokerErr(err) || retry.Temporary(err) ||
		errors.Is(err, kgo.ErrRecordTimeout) || errors.Is(err, kgo.ErrRecordRetries) || errors.Is(err, kgo.ErrMaxBuffered)
}

// PermanentDeliveryError only parks records that require a data or configuration
// change. An unrecognized transport failure must not disable outbox retries.
func PermanentDeliveryError(err error) bool {
	return errors.Is(err, kerr.MessageTooLarge) || errors.Is(err, kerr.RecordListTooLarge) ||
		errors.Is(err, kerr.InvalidRecord) || errors.Is(err, kerr.InvalidTopicException) ||
		errors.Is(err, kerr.UnsupportedForMessageFormat) || errors.Is(err, kerr.TopicAuthorizationFailed) ||
		errors.Is(err, kerr.ClusterAuthorizationFailed)
}

func FailureReason(err error) string {
	var e *kerr.Error
	if errors.As(err, &e) {
		return e.Message
	}

	switch {
	case errors.Is(err, kgo.ErrRecordTimeout):
		return "record_timeout"
	case errors.Is(err, kgo.ErrRecordRetries):
		return "record_retries"
	case errors.Is(err, kgo.ErrMaxBuffered):
		return "producer_buffer_full"
	default:
		return logging.ErrorType(err)
	}
}
