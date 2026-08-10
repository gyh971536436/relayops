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

func TestIdempotencyKeyRejectsDifferentArguments(t *testing.T) {
	var calls atomic.Int32
	s := newServer("secret", "http://demo", "demo")
	s.http = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"ok":true}`)), Header: make(http.Header)}, nil
	})}
	first := `{"tool_call_id":"1","tool_name":"rollback_demo_deployment","idempotency_key":"key","arguments":{"service":"order-service","environment":"staging","expected_current_version":"v42","target_version":"v41"}}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/internal/v1/executions", strings.NewReader(first))
	req.Header.Set("X-RelayOps-Internal-Token", "secret")
	s.handler().ServeHTTP(rec, req)
	stored := s.results["key"]
	stored.RequestSHA256 = "different"
	s.results["key"] = stored
	rec = httptest.NewRecorder()
	req = httptest.NewRequest("POST", "/internal/v1/executions", strings.NewReader(first))
	req.Header.Set("X-RelayOps-Internal-Token", "secret")
	s.handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status=%d", rec.Code)
	}
	if calls.Load() != 1 {
		t.Fatalf("calls=%d", calls.Load())
	}
}

func TestPersistentResultSurvivesRestart(t *testing.T) {
	path := t.TempDir() + "/state.json"
	s, err := newPersistentServer("secret", "http://demo", "demo", path)
	if err != nil {
		t.Fatal(err)
	}
	s.results["key"] = storedResult{RequestSHA256: "hash", Result: executeResult{ExecutionID: "one", Status: "SUCCEEDED"}}
	if err = s.persist(); err != nil {
		t.Fatal(err)
	}
	loaded, err := newPersistentServer("secret", "http://demo", "demo", path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.results["key"].Result.ExecutionID != "one" {
		t.Fatal("persistent result missing")
	}
}

func TestLookupReconcilesFromTargetIdempotencyRecord(t *testing.T) {
	s := newServer("secret", "http://demo", "demo-secret")
	s.http = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method != http.MethodGet || r.URL.Path != "/internal/v1/rollbacks/missing-locally" {
			t.Fatalf("unexpected reconciliation request %s %s", r.Method, r.URL.Path)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"status":"rolled_back"}`)), Header: make(http.Header)}, nil
	})}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/internal/v1/executions/missing-locally", nil)
	request.Header.Set("X-RelayOps-Internal-Token", "secret")
	s.handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"SUCCEEDED"`) {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}
