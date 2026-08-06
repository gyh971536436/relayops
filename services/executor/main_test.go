package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestExecutorAllowlistAndIdempotency(t *testing.T) {
	var calls atomic.Int32
	s := newServer("secret", "http://demo-order", "demo-secret")
	s.http = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"status":"rolled_back"}`)), Header: make(http.Header)}, nil
	})}
	body := `{"tool_call_id":"tc-1","tool_name":"rollback_demo_deployment","idempotency_key":"same-key","arguments":{"service":"order-service","environment":"staging","expected_current_version":"v42","target_version":"v41"}}`
	for range 2 {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/internal/v1/executions", strings.NewReader(body))
		request.Header.Set("X-RelayOps-Internal-Token", "secret")
		s.handler().ServeHTTP(recorder, request)
		if recorder.Code != 200 {
			t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("side effect calls=%d", calls.Load())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) { return fn(request) }

func TestExecutorRejectsInventedTool(t *testing.T) {
	s := newServer("secret", "http://unused", "demo-secret")
	input, _ := json.Marshal(executeRequest{ToolCallID: "1", ToolName: "run_shell", IdempotencyKey: "k", Arguments: json.RawMessage(`{}`)})
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/internal/v1/executions", strings.NewReader(string(input)))
	request.Header.Set("X-RelayOps-Internal-Token", "secret")
	s.handler().ServeHTTP(recorder, request)
	if recorder.Code != 422 {
		t.Fatalf("status=%d", recorder.Code)
	}
}
