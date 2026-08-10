package telemetry

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type captureTransport struct{ received chan<- string }

func (transport captureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	body, _ := io.ReadAll(r.Body)
	transport.received <- r.URL.Path + "\n" + string(body)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}")), Header: make(http.Header)}, nil
}

func TestTraceID(t *testing.T) {
	id := NewTraceID()
	if !ValidTraceID(id) {
		t.Fatalf("invalid trace id %s", id)
	}
	if ValidTraceID("00000000000000000000000000000000") {
		t.Fatal("zero trace id accepted")
	}
	if Traceparent(id) != "00-"+id+"-0000000000000001-01" {
		t.Fatal("bad traceparent")
	}
}

func TestExportHTTPSpanUsesOTLPHTTP(t *testing.T) {
	received := make(chan string, 1)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector.invalid:4318")
	metrics := NewMetrics()
	metrics.httpClient.Transport = captureTransport{received: received}
	traceID := NewTraceID()
	ctx := Context(context.Background(), traceID)
	start := time.Now().Add(-time.Millisecond)
	metrics.ExportHTTPSpan(ctx, "GET", "/health/live", 200, start, time.Now())
	select {
	case payload := <-received:
		if !strings.HasPrefix(payload, "/v1/traces\n") || !strings.Contains(payload, traceID) || !strings.Contains(payload, "relayops-core") {
			t.Fatalf("unexpected OTLP payload: %s", payload)
		}
	case <-time.After(time.Second):
		t.Fatal("OTLP span was not exported")
	}
}

func TestPrometheusUsesBoundedRouteLabels(t *testing.T) {
	metrics := NewMetrics()
	metrics.ObserveHTTP("GET", "/api/v1/agent-runs/{runID}/trace", 200, 25*time.Millisecond)
	output := metrics.Prometheus()
	if !strings.Contains(output, `method="GET",route="/api/v1/agent-runs/{runID}/trace",status="200"`) {
		t.Fatalf("missing metric labels: %s", output)
	}
	if !strings.Contains(output, `le="0.05"} 1`) {
		t.Fatalf("missing cumulative histogram bucket: %s", output)
	}
}
