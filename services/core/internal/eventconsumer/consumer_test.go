package eventconsumer

import (
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestRetryCount(t *testing.T) {
	if got := retryCount(nil); got != 0 {
		t.Fatalf("empty headers count=%d", got)
	}
	if got := retryCount([]kafka.Header{{Key: "x-retry-count", Value: []byte("2")}}); got != 2 {
		t.Fatalf("count=%d", got)
	}
	if got := retryCount([]kafka.Header{{Key: "x-retry-count", Value: []byte("bad")}}); got != 0 {
		t.Fatalf("invalid count=%d", got)
	}
}
