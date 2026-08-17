package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFaultInjectionProducesRealEvidence(t *testing.T) {
	l := newLab()
	inject := httptest.NewRecorder()
	l.handler().ServeHTTP(inject, httptest.NewRequest(http.MethodPost, "/api/demo/fault", strings.NewReader(`{"mode":"v42-regression"}`)))
	if inject.Code != http.StatusOK {
		t.Fatalf("inject status=%d body=%s", inject.Code, inject.Body.String())
	}
	metrics := httptest.NewRecorder()
	l.handler().ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/api/observability/metrics", nil))
	var body struct {
		Data []struct {
			Attributes map[string]any `json:"attributes"`
		} `json:"data"`
	}
	if err := json.NewDecoder(metrics.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	topology := httptest.NewRecorder()
	l.handler().ServeHTTP(topology, httptest.NewRequest(http.MethodGet, "/api/observability/topology?service=order-service", nil))
	if topology.Code != http.StatusOK {
		t.Fatalf("topology status=%d", topology.Code)
	}
	if body.Data[0].Attributes["error_rate"].(float64) < .30 {
		t.Fatalf("expected injected failures: %#v", body)
	}
}

func TestRollbackIsAuthorizedAndIdempotent(t *testing.T) {
	l := newLab()
	l.handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/api/demo/fault", strings.NewReader(`{"mode":"v42-regression"}`)))
	body := `{"service":"order-service","environment":"staging","expected_current_version":"v42","target_version":"v41"}`
	for range 2 {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/internal/v1/rollback", strings.NewReader(body))
		request.Header.Set("X-RelayOps-Internal-Token", l.internalToken)
		request.Header.Set("Idempotency-Key", "incident:1:rollback")
		l.handler().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
		}
	}
	l.mu.RLock()
	version, count := l.version, l.rollbackCount
	l.mu.RUnlock()
	if version != "v41" || count != 1 {
		t.Fatalf("version=%s rollback_count=%d", version, count)
	}
}
