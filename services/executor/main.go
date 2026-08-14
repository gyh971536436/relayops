// executor 是确定性的 Token 保护副作用边界，只接受注册工具，并持久化幂等结果供重放/对账。
package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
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
	keyLocks                  sync.Map
	results                   map[string]storedResult
	stateFile                 string
}
type storedResult struct {
	RequestSHA256 string        `json:"request_sha256"`
	Result        executeResult `json:"result"`
}

// newServer 创建带有界 HTTP 传输和内存结果缓存的 Executor；newPersistentServer 再增加演示持久化文件。
func newServer(token, demoURL, demoToken string) *server {
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment, DialContext: (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext, MaxIdleConns: 100, MaxIdleConnsPerHost: 20, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 3 * time.Second, ForceAttemptHTTP2: true}
	return &server{token: token, demoURL: strings.TrimRight(demoURL, "/"), demoToken: demoToken, http: &http.Client{Timeout: 5 * time.Second, Transport: transport}, results: make(map[string]storedResult)}
}

// newPersistentServer 在接收请求前恢复幂等账本。
func newPersistentServer(token, demoURL, demoToken, stateFile string) (*server, error) {
	s := newServer(token, demoURL, demoToken)
	s.stateFile = stateFile
	if stateFile == "" {
		return s, nil
	}
	body, err := os.ReadFile(stateFile)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if len(body) > 0 && json.Unmarshal(body, &s.results) != nil {
		return nil, errors.New("invalid executor state file")
	}
	return s, nil
}

// handler 注册探活、执行和按幂等键查询路由，构成 Executor 内部 HTTP 面。
func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("POST /internal/v1/executions", s.execute)
	mux.HandleFunc("GET /internal/v1/executions/{key}", s.lookup)
	return mux
}

// execute 校验内部 Token 与注册工具，按幂等键串行执行或重放，并把结果写入账本。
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
	requestHash := hashRequest(input)
	// 同一幂等键仍串行，互不相关的执行可以并发访问下游；全局锁只保护账本快照。
	keyLock := s.lockForKey(input.IdempotencyKey)
	keyLock.Lock()
	defer keyLock.Unlock()
	s.mu.Lock()
	if existing, ok := s.results[input.IdempotencyKey]; ok {
		s.mu.Unlock()
		if existing.RequestSHA256 != requestHash {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "idempotency key reused with different request"})
			return
		}
		result := existing.Result
		result.Replayed = true
		writeJSON(w, 200, map[string]any{"data": result})
		return
	}
	s.mu.Unlock()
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
	s.mu.Lock()
	s.results[input.IdempotencyKey] = storedResult{RequestSHA256: requestHash, Result: result}
	if err = s.persist(); err != nil {
		s.mu.Unlock()
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "persist execution result"})
		return
	}
	s.mu.Unlock()
	writeJSON(w, 200, map[string]any{"data": result})
}

// lockForKey 为同一幂等键返回串行 Mutex，避免并发对下游重复执行同一副作用。
func (s *server) lockForKey(key string) *sync.Mutex {
	value, _ := s.keyLocks.LoadOrStore(key, &sync.Mutex{})
	return value.(*sync.Mutex)
}

// lookup 按幂等键返回已持久化结果；本地缺失时向 demo-order 对账，供重放与未知执行调和。
func (s *server) lookup(w http.ResponseWriter, r *http.Request) {
	if !constantEqual(r.Header.Get("X-RelayOps-Internal-Token"), s.token) {
		writeJSON(w, 401, map[string]string{"error": "invalid internal token"})
		return
	}
	key := r.PathValue("key")
	s.mu.Lock()
	stored, ok := s.results[key]
	s.mu.Unlock()
	if !ok {
		request, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, s.demoURL+"/internal/v1/rollbacks/"+key, nil)
		request.Header.Set("X-RelayOps-Internal-Token", s.demoToken)
		response, err := s.http.Do(request)
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "target reconciliation unavailable"})
			return
		}
		defer response.Body.Close()
		if response.StatusCode == http.StatusNotFound {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
			return
		}
		body, _ := io.ReadAll(io.LimitReader(response.Body, 32<<10))
		if response.StatusCode != http.StatusOK || !json.Valid(body) {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "invalid target reconciliation response"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"data": executeResult{ExecutionID: key, Status: "SUCCEEDED", Replayed: true, Output: body}})
		return
	}
	result := stored.Result
	result.Replayed = true
	writeJSON(w, 200, map[string]any{"data": result})
}
// hashRequest 计算工具名与参数的 SHA-256，用于检测幂等键被不同请求复用。
func hashRequest(input executeRequest) string {
	var compact bytes.Buffer
	_ = json.Compact(&compact, input.Arguments)
	sum := sha256.Sum256(append([]byte(input.ToolName+":"), compact.Bytes()...))
	return hex.EncodeToString(sum[:])
}
// persist 把幂等账本原子写入演示状态文件，保证 Executor 重启后仍可重放。
func (s *server) persist() error {
	if s.stateFile == "" {
		return nil
	}
	body, err := json.Marshal(s.results)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(s.stateFile), 0700); err != nil {
		return err
	}
	temp := s.stateFile + ".tmp"
	if err = os.WriteFile(temp, body, 0600); err != nil {
		return err
	}
	return os.Rename(temp, s.stateFile)
}

// validate 只允许注册的 rollback_demo_deployment 及其固定策略参数，拒绝未登记工具。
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

// constantEqual 以常量时间比较内部 Token，避免时序旁路泄露鉴权结果。
func constantEqual(left, right string) bool {
	return len(left) > 0 && len(right) > 0 && len(left) == len(right) && subtle.ConstantTimeCompare([]byte(left), []byte(right)) == 1
}
// writeJSON 写出 Executor 内部 API 的 JSON 响应。
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// main 启动 Token 保护的 Executor HTTP 服务，并在监听前加载幂等账本。
func main() {
	addr := getenv("HTTP_ADDR", ":8070")
	service, err := newPersistentServer(getenv("EXECUTOR_INTERNAL_TOKEN", "local-executor-secret"), getenv("DEMO_ORDER_BASE_URL", "http://localhost:8090"), getenv("DEMO_INTERNAL_TOKEN", "local-demo-secret"), getenv("EXECUTOR_STATE_FILE", "/data/executions.json"))
	if err != nil {
		slog.Error("load executor state", "error", err)
		os.Exit(1)
	}
	handler := service.handler()
	slog.Info("relayops executor listening", "addr", addr)
	if err := http.ListenAndServe(addr, handler); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("executor stopped", "error", err)
		os.Exit(1)
	}
}

// getenv 读取环境变量，缺失时回退到本地演示默认值。
func getenv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
