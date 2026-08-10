package telemetry

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type traceKey struct{}

func NewTraceID() string {
	value := make([]byte, 16)
	_, _ = rand.Read(value)
	return hex.EncodeToString(value)
}

func ValidTraceID(value string) bool {
	if len(value) != 32 || value == "00000000000000000000000000000000" {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil && value == strings.ToLower(value)
}

func Context(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceKey{}, traceID)
}

func TraceID(ctx context.Context) string {
	value, _ := ctx.Value(traceKey{}).(string)
	return value
}

func Traceparent(traceID string) string { return "00-" + traceID + "-0000000000000001-01" }

type Metrics struct {
	mu           sync.Mutex
	httpRequests map[string]uint64
	httpDuration map[string]time.Duration
	httpBuckets  map[string][6]uint64
	traceWrites  uint64
	otelEndpoint string
	httpClient   *http.Client
}

func NewMetrics() *Metrics {
	return &Metrics{
		httpRequests: map[string]uint64{},
		httpDuration: map[string]time.Duration{},
		httpBuckets:  map[string][6]uint64{},
		otelEndpoint: strings.TrimRight(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"), "/"),
		httpClient:   &http.Client{Timeout: 2 * time.Second},
	}
}

func metricKey(method, route string, status int) string {
	return method + "\x00" + route + "\x00" + strconv.Itoa(status)
}

func splitMetricKey(key string) (string, string, string) {
	parts := strings.SplitN(key, "\x00", 3)
	if len(parts) != 3 {
		return "unknown", "unknown", "0"
	}
	return parts[0], parts[1], parts[2]
}

func (m *Metrics) ObserveHTTP(method, route string, status int, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := metricKey(method, route, status)
	m.httpRequests[key]++
	m.httpDuration[key] += elapsed
	limits := []time.Duration{10 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond, time.Second, time.Duration(1<<63 - 1)}
	buckets := m.httpBuckets[key]
	for index, limit := range limits {
		if elapsed <= limit {
			buckets[index]++
		}
	}
	m.httpBuckets[key] = buckets
}

func (m *Metrics) TraceWrite() {
	m.mu.Lock()
	m.traceWrites++
	m.mu.Unlock()
}

func (m *Metrics) Prometheus() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]string, 0, len(m.httpRequests))
	for key := range m.httpRequests {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := "# TYPE relayops_http_requests_total counter\n"
	for _, key := range keys {
		method, route, status := splitMetricKey(key)
		out += fmt.Sprintf("relayops_http_requests_total{method=%q,route=%q,status=%q} %d\n", method, route, status, m.httpRequests[key])
	}
	out += "# TYPE relayops_trace_writes_total counter\n" + fmt.Sprintf("relayops_trace_writes_total %d\n", m.traceWrites)
	out += "# TYPE relayops_http_request_duration_seconds histogram\n"
	labels := []string{"0.01", "0.05", "0.1", "0.25", "1", "+Inf"}
	for _, key := range keys {
		method, route, status := splitMetricKey(key)
		buckets := m.httpBuckets[key]
		for index, count := range buckets {
			out += fmt.Sprintf("relayops_http_request_duration_seconds_bucket{method=%q,route=%q,status=%q,le=%q} %d\n", method, route, status, labels[index], count)
		}
		out += fmt.Sprintf("relayops_http_request_duration_seconds_sum{method=%q,route=%q,status=%q} %.6f\n", method, route, status, m.httpDuration[key].Seconds())
		out += fmt.Sprintf("relayops_http_request_duration_seconds_count{method=%q,route=%q,status=%q} %d\n", method, route, status, m.httpRequests[key])
	}
	return out
}

// ExportHTTPSpan emits the standard OTLP/HTTP JSON representation. Export is
// intentionally best-effort: observability must never make an incident API fail.
func (m *Metrics) ExportHTTPSpan(ctx context.Context, method, route string, status int, startedAt, finishedAt time.Time) {
	if m.otelEndpoint == "" {
		return
	}
	traceID := TraceID(ctx)
	if !ValidTraceID(traceID) {
		return
	}
	spanBytes := make([]byte, 8)
	_, _ = rand.Read(spanBytes)
	statusCode := 1
	if status >= http.StatusInternalServerError {
		statusCode = 2
	}
	payload := map[string]any{"resourceSpans": []any{map[string]any{
		"resource": map[string]any{"attributes": []any{map[string]any{"key": "service.name", "value": map[string]any{"stringValue": "relayops-core"}}}},
		"scopeSpans": []any{map[string]any{
			"scope": map[string]any{"name": "relayops/httpapi"},
			"spans": []any{map[string]any{
				"traceId": traceID, "spanId": hex.EncodeToString(spanBytes), "name": method + " " + route, "kind": 2,
				"startTimeUnixNano": strconv.FormatInt(startedAt.UnixNano(), 10), "endTimeUnixNano": strconv.FormatInt(finishedAt.UnixNano(), 10),
				"attributes": []any{
					map[string]any{"key": "http.request.method", "value": map[string]any{"stringValue": method}},
					map[string]any{"key": "http.route", "value": map[string]any{"stringValue": route}},
					map[string]any{"key": "http.response.status_code", "value": map[string]any{"intValue": strconv.Itoa(status)}},
				},
				"status": map[string]any{"code": statusCode},
			}},
		}},
	}}}
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	go func() {
		req, requestErr := http.NewRequestWithContext(context.Background(), http.MethodPost, m.otelEndpoint+"/v1/traces", bytes.NewReader(body))
		if requestErr != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		response, requestErr := m.httpClient.Do(req)
		if requestErr == nil {
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
		}
	}()
}
