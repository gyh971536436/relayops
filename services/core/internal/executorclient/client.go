// client.go 是带超时、认证和连接池配置的 Executor HTTP 客户端。
package executorclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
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
type UnknownOutcomeError struct{ Cause error }

type RetryableError struct{ Cause error }

type PermanentError struct{ Cause error }

func (e *UnknownOutcomeError) Error() string { return "executor outcome unknown: " + e.Cause.Error() }
func (e *RetryableError) Error() string      { return "executor retryable error: " + e.Cause.Error() }
func (e *PermanentError) Error() string      { return "executor rejected execution: " + e.Cause.Error() }

func New(baseURL, token string) *Client {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment, DialContext: (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns: 100, MaxIdleConnsPerHost: 20, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 3 * time.Second,
		ExpectContinueTimeout: time.Second, ForceAttemptHTTP2: true,
	}
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), token: token, http: &http.Client{Timeout: 8 * time.Second, Transport: transport}}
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
		return domain.ExecuteToolResult{}, &UnknownOutcomeError{Cause: err}
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 2048))
		cause := fmt.Errorf("executor returned %s: %s", response.Status, strings.TrimSpace(string(body)))
		if response.StatusCode >= 500 {
			return domain.ExecuteToolResult{}, &UnknownOutcomeError{Cause: cause}
		}
		if response.StatusCode == http.StatusTooManyRequests {
			return domain.ExecuteToolResult{}, &RetryableError{Cause: cause}
		}
		return domain.ExecuteToolResult{}, &PermanentError{Cause: cause}
	}
	var envelope struct {
		Data domain.ExecuteToolResult `json:"data"`
	}
	if err = json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		return domain.ExecuteToolResult{}, &UnknownOutcomeError{Cause: err}
	}
	return envelope.Data, nil
}

func (c *Client) Lookup(ctx context.Context, key string) (domain.ExecuteToolResult, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/internal/v1/executions/"+key, nil)
	if err != nil {
		return domain.ExecuteToolResult{}, false, err
	}
	req.Header.Set("X-RelayOps-Internal-Token", c.token)
	response, err := c.http.Do(req)
	if err != nil {
		return domain.ExecuteToolResult{}, false, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound {
		return domain.ExecuteToolResult{}, false, nil
	}
	if response.StatusCode != http.StatusOK {
		return domain.ExecuteToolResult{}, false, fmt.Errorf("executor lookup returned %s", response.Status)
	}
	var envelope struct {
		Data domain.ExecuteToolResult `json:"data"`
	}
	if err = json.NewDecoder(response.Body).Decode(&envelope); err != nil {
		return domain.ExecuteToolResult{}, false, err
	}
	return envelope.Data, true, nil
}
