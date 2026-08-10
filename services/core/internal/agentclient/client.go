package agentclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/relayops/relayops/services/core/internal/domain"
)

type Client struct {
	baseURL, callbackBaseURL, token string
	http                            *http.Client
}

func New(baseURL, callbackBaseURL, token string) *Client {
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), callbackBaseURL: strings.TrimRight(callbackBaseURL, "/"), token: token, http: &http.Client{Timeout: 5 * time.Second}}
}

func (c *Client) Start(ctx context.Context, run domain.AgentRun, incident domain.Incident) error {
	body := map[string]any{
		"run_id":       run.ID,
		"incident":     map[string]any{"incident_id": incident.ID, "room_id": incident.RoomID, "title": incident.Title, "severity": incident.Severity, "service_name": incident.ServiceName, "environment": incident.Environment},
		"limits":       map[string]any{"deadline_seconds": max(3, int(time.Until(run.DeadlineAt).Seconds())), "max_tool_calls": run.StepBudget, "token_budget": run.TokenBudget},
		"callback_url": fmt.Sprintf("%s/internal/v1/agent-runs/%s/steps", c.callbackBaseURL, run.ID), "callback_token": c.token,
	}
	encoded, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/runs", bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("agent runtime returned %s", resp.Status)
	}
	return nil
}

func (c *Client) Verify(ctx context.Context, run domain.AgentRun, incident domain.Incident, toolCallID string) error {
	body := map[string]any{
		"run_id": run.ID, "tool_call_id": toolCallID,
		"incident":     map[string]any{"incident_id": incident.ID, "room_id": incident.RoomID, "title": incident.Title, "severity": incident.Severity, "service_name": incident.ServiceName, "environment": incident.Environment},
		"callback_url": fmt.Sprintf("%s/internal/v1/agent-runs/%s/steps", c.callbackBaseURL, run.ID), "callback_token": c.token,
	}
	encoded, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/verifications", bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("agent verifier returned %s", resp.Status)
	}
	return nil
}
