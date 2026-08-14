package httpapi

import (
	"bytes"
	"net/http/httptest"
	"testing"

	"github.com/relayops/relayops/services/core/internal/domain"
)

func TestValidToken(t *testing.T) {
	tests := []struct {
		name     string
		provided string
		expected string
		want     bool
	}{
		{name: "matching non-empty token", provided: "relayops-secret", expected: "relayops-secret", want: true},
		{name: "empty configuration is closed", provided: "", expected: "", want: false},
		{name: "missing request token", provided: "", expected: "relayops-secret", want: false},
		{name: "missing configured token", provided: "relayops-secret", expected: "", want: false},
		{name: "different value", provided: "relayops-secret", expected: "other-secret", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := validToken(tt.provided, tt.expected); got != tt.want {
				t.Fatalf("validToken() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestDecodeJSONRejectsTrailingValue(t *testing.T) {
	request := httptest.NewRequest("POST", "/", bytes.NewBufferString(`{"value":1} {"value":2}`))
	recorder := httptest.NewRecorder()
	var input struct {
		Value int `json:"value"`
	}
	if decodeJSON(recorder, request, &input) {
		t.Fatal("尾随的第二段 JSON 必须被拒绝")
	}
	if recorder.Code != 400 {
		t.Fatalf("status=%d", recorder.Code)
	}
}

func TestProposesRollback(t *testing.T) {
	if !proposesRollback([]byte(`{"proposed_tool":"rollback_demo_deployment"}`)) {
		t.Fatal("expected explicit rollback proposal to be accepted")
	}
	for _, value := range [][]byte{
		[]byte(`{"recommended_action":"rollback"}`),
		[]byte(`{"proposed_tool":"query_metrics"}`),
		[]byte(`not-json`),
	} {
		if proposesRollback(value) {
			t.Fatalf("unexpected rollback proposal for %s", value)
		}
	}
}
func TestRBACRoles(t *testing.T) {
	if canRespond("VIEWER") {
		t.Fatal("viewer must be read-only")
	}
	for _, role := range []string{"RESPONDER", "APPROVER", "ADMIN"} {
		if !canRespond(role) {
			t.Fatalf("%s should respond", role)
		}
	}
}

func TestSocketDeliveryKeepsOutOfOrderEventsAndDropsDuplicates(t *testing.T) {
	delivery := newSocketDelivery(10, 2)
	if delivery.Accept(domain.RoomEvent{ID: "old", RoomSeq: 10}) {
		t.Fatal("连接前的历史事件应由 HTTP 补拉处理")
	}
	if !delivery.Accept(domain.RoomEvent{ID: "event-12", RoomSeq: 12}) || !delivery.Accept(domain.RoomEvent{ID: "event-11", RoomSeq: 11}) {
		t.Fatal("跨实例乱序的新事件都应交给客户端排序")
	}
	if delivery.Accept(domain.RoomEvent{ID: "event-12", RoomSeq: 12}) {
		t.Fatal("近期重复事件不应重复写入 WebSocket")
	}
}
