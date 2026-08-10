package storage

import (
	"testing"
	"time"
)

func TestExecutionBackoffIsExponentialAndCapped(t *testing.T) {
	cases := []struct {
		attempt int
		want    time.Duration
	}{{1, time.Second}, {2, 2 * time.Second}, {3, 4 * time.Second}, {6, 32 * time.Second}, {20, 32 * time.Second}}
	for _, test := range cases {
		if got := executionBackoff(test.attempt); got != test.want {
			t.Fatalf("attempt=%d got=%s want=%s", test.attempt, got, test.want)
		}
	}
}
