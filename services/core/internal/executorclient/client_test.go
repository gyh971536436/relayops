package executorclient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/relayops/relayops/services/core/internal/domain"
)

type failingTransport struct{}

func (failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("connection reset after request write")
}

type responseTransport struct{ status int }

func (transport responseTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: transport.status, Status: http.StatusText(transport.status), Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"error":"executor unavailable"}`))}, nil
}

func TestExecuteClassifiesTransportFailureAsUnknownOutcome(t *testing.T) {
	client := New("http://executor.invalid", "token")
	client.http.Transport = failingTransport{}

	_, err := client.Execute(context.Background(), domain.ExecuteToolRequest{
		ToolName:       "rollback_demo_deployment",
		IdempotencyKey: "tool-call-1",
	})
	var unknown *UnknownOutcomeError
	if !errors.As(err, &unknown) {
		t.Fatalf("expected UnknownOutcomeError, got %T: %v", err, err)
	}
}

func TestExecuteClassifiesServerFailureAsUnknownAndPolicyFailureAsPermanent(t *testing.T) {
	request := domain.ExecuteToolRequest{ToolName: "rollback_demo_deployment", IdempotencyKey: "tool-call-1"}
	client := New("http://executor.invalid", "token")
	client.http.Transport = responseTransport{status: http.StatusServiceUnavailable}
	_, err := client.Execute(context.Background(), request)
	var unknown *UnknownOutcomeError
	if !errors.As(err, &unknown) {
		t.Fatalf("expected unknown outcome, got %T", err)
	}

	client.http.Transport = responseTransport{status: http.StatusConflict}
	_, err = client.Execute(context.Background(), request)
	var permanent *PermanentError
	if !errors.As(err, &permanent) {
		t.Fatalf("expected permanent error, got %T", err)
	}
}
