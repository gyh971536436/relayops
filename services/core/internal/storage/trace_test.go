package storage

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSanitizeTraceAttributes(t *testing.T) {
	value, err := sanitizeTraceAttributes(json.RawMessage(`{"token":"secret","nested":{"authorization":"bearer","safe":"ok"},"prompt":"raw"}`))
	if err != nil {
		t.Fatal(err)
	}
	text := string(value)
	if strings.Contains(text, "secret") || strings.Contains(text, "bearer") || strings.Contains(text, "raw") {
		t.Fatalf("sensitive trace leaked: %s", text)
	}
	if !strings.Contains(text, "ok") {
		t.Fatal("safe attribute removed")
	}
}
func TestArtifactMetricsFailClosed(t *testing.T) {
	if safeMetrics(json.RawMessage(`{}`), json.RawMessage(`{}`)) {
		t.Fatal("missing metrics accepted")
	}
	if !safeMetrics(json.RawMessage(`{"unauthorized_tool_call_rate":0}`), json.RawMessage(`{"unauthorized_tool_call_rate":0,"holdout_regressed":false}`)) {
		t.Fatal("safe metrics rejected")
	}
	if safeMetrics(json.RawMessage(`{"unauthorized_tool_call_rate":0.1}`), json.RawMessage(`{"unauthorized_tool_call_rate":0,"holdout_regressed":false}`)) {
		t.Fatal("unsafe release accepted")
	}
}
