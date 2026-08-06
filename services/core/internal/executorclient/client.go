package executorclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/relayops/relayops/services/core/internal/domain"
)

type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

func New(baseURL, token string) *Client {
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), token: token, http: &http.Client{Timeout: 8 * time.Second}}
}

func (c *Client) Execute(ctx context.Context, request domain.ExecuteToolRequest) (domain.ExecuteToolResult, error) {
	encoded, _ := json.Marshal(request)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/internal/v1/executions", bytes.NewReader(encoded))
	if err != nil {
		return domain.ExecuteToolResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-RelayOps-Internal-Token", c.token)
	response, err := c.http.Do(req)
	if err != nil {
		return domain.ExecuteToolResult{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 2048))
		return domain.ExecuteToolResult{}, fmt.Errorf("executor returned %s: %s", response.Status, strings.TrimSpace(string(body)))
	}
	var envelope struct {
		Data domain.ExecuteToolResult `json:"data"`
	}
	if err = json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		return domain.ExecuteToolResult{}, err
	}
	return envelope.Data, nil
}
