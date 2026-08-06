package main

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type executeRequest struct {
	ToolCallID     string          `json:"tool_call_id"`
	ToolName       string          `json:"tool_name"`
	Arguments      json.RawMessage `json:"arguments"`
	IdempotencyKey string          `json:"idempotency_key"`
}

type executeResult struct {
	ExecutionID string          `json:"execution_id"`
	Status      string          `json:"status"`
	Replayed    bool            `json:"replayed"`
	Output      json.RawMessage `json:"output"`
}

type server struct {
	token, demoURL, demoToken string
	http                      *http.Client
	mu                        sync.Mutex
	results                   map[string]executeResult
}

func newServer(token, demoURL, demoToken string) *server {
	return &server{token: token, demoURL: strings.TrimRight(demoURL, "/"), demoToken: demoToken, http: &http.Client{Timeout: 5 * time.Second}, results: make(map[string]executeResult)}
}

func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("POST /internal/v1/executions", s.execute)
	return mux
}

func (s *server) execute(w http.ResponseWriter, r *http.Request) {
	if !constantEqual(r.Header.Get("X-RelayOps-Internal-Token"), s.token) {
		writeJSON(w, 401, map[string]string{"error": "invalid internal token"})
		return
	}
	var input executeRequest
	if json.NewDecoder(io.LimitReader(r.Body, 32<<10)).Decode(&input) != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid request"})
		return
	}
	if err := validate(input); err != nil {
		writeJSON(w, 422, map[string]string{"error": err.Error()})
		return
	}
	// Serialize by idempotency key. A production version would use Redis/DB because
	// process memory only protects one replica; demo-order provides the durable side-effect guard.
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.results[input.IdempotencyKey]; ok {
		existing.Replayed = true
		writeJSON(w, 200, map[string]any{"data": existing})
		return
	}
	request, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, s.demoURL+"/internal/v1/rollback", bytes.NewReader(input.Arguments))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", input.IdempotencyKey)
	request.Header.Set("X-RelayOps-Internal-Token", s.demoToken)
	response, err := s.http.Do(request)
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": err.Error()})
		return
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(response.Body, 32<<10))
	if response.StatusCode != http.StatusOK {
		writeJSON(w, response.StatusCode, map[string]string{"error": strings.TrimSpace(string(body))})
		return
	}
	if !json.Valid(body) {
		writeJSON(w, 502, map[string]string{"error": "invalid tool response"})
		return
	}
	result := executeResult{ExecutionID: input.ToolCallID, Status: "SUCCEEDED", Output: body}
	s.results[input.IdempotencyKey] = result
	writeJSON(w, 200, map[string]any{"data": result})
}

func validate(input executeRequest) error {
	if input.ToolCallID == "" || input.IdempotencyKey == "" {
		return errors.New("tool_call_id and idempotency_key are required")
	}
	if input.ToolName != "rollback_demo_deployment" {
		return fmt.Errorf("tool %q is not registered", input.ToolName)
	}
	var args struct{ Service, Environment, Expected, Target string }
	var raw map[string]string
	if json.Unmarshal(input.Arguments, &raw) != nil {
		return errors.New("arguments must be an object")
	}
	args.Service, args.Environment = raw["service"], raw["environment"]
	args.Expected, args.Target = raw["expected_current_version"], raw["target_version"]
	if args.Service != "order-service" || args.Environment != "staging" || args.Expected != "v42" || args.Target != "v41" {
		return errors.New("arguments violate rollback policy")
	}
	return nil
}

func constantEqual(left, right string) bool {
	return len(left) == len(right) && subtle.ConstantTimeCompare([]byte(left), []byte(right)) == 1
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func main() {
	addr := getenv("HTTP_ADDR", ":8070")
	handler := newServer(getenv("EXECUTOR_INTERNAL_TOKEN", "local-executor-secret"), getenv("DEMO_ORDER_BASE_URL", "http://localhost:8090"), getenv("DEMO_INTERNAL_TOKEN", "local-demo-secret")).handler()
	slog.Info("relayops executor listening", "addr", addr)
	if err := http.ListenAndServe(addr, handler); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("executor stopped", "error", err)
		os.Exit(1)
	}
}

func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
