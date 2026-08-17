// demo-order 是确定性的下游演示服务，用于模拟发布回归、指标和幂等回滚目标。
package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type faultMode string

const (
	healthy       faultMode = "healthy"
	v42Regression faultMode = "v42-regression"
)

type logRecord struct {
	Time    time.Time `json:"time"`
	Level   string    `json:"level"`
	Message string    `json:"message"`
	Region  string    `json:"region"`
	Version string    `json:"version"`
}

type lab struct {
	mu            sync.RWMutex
	mode          faultMode
	version       string
	deployedAt    time.Time
	previous      string
	requests      atomic.Int64
	failures      atomic.Int64
	latencySum    atomic.Int64
	logs          []logRecord
	internalToken string
	rollbacks     map[string]rollbackResult
	rollbackCount int
}

type rollbackRequest struct {
	Service                string `json:"service"`
	Environment            string `json:"environment"`
	ExpectedCurrentVersion string `json:"expected_current_version"`
	TargetVersion          string `json:"target_version"`
}

type rollbackResult struct {
	Status        string    `json:"status"`
	FromVersion   string    `json:"from_version"`
	TargetVersion string    `json:"target_version"`
	ExecutedAt    time.Time `json:"executed_at"`
	Replayed      bool      `json:"replayed"`
}

// newLab 创建健康态演示实验室，默认跑 v41 订单服务并预置内部 Token。
func newLab() *lab {
	token := os.Getenv("DEMO_INTERNAL_TOKEN")
	if token == "" {
		token = "local-demo-secret"
	}
	return &lab{mode: healthy, version: "v41", previous: "v40", deployedAt: time.Now().UTC().Add(-20 * time.Minute), internalToken: token, rollbacks: make(map[string]rollbackResult)}
}

// order 模拟一次订单请求：健康态快速成功，v42 回归则注入确定延迟与 33% 失败。
func (l *lab) order(region string) (int, time.Duration, string) {
	sequence := l.requests.Add(1)
	l.mu.RLock()
	mode, version := l.mode, l.version
	l.mu.RUnlock()
	latency := 42 * time.Millisecond
	if mode == v42Regression {
		latency = 620 * time.Millisecond
		if sequence%3 == 0 { // deterministic 33%, stable enough for an interview demo
			l.failures.Add(1)
			l.latencySum.Add(latency.Milliseconds())
			l.mu.Lock()
			l.logs = append(l.logs, logRecord{Time: time.Now().UTC(), Level: "ERROR", Message: "currency resolver: unsupported region code", Region: region, Version: version})
			if len(l.logs) > 500 {
				l.logs = l.logs[len(l.logs)-500:]
			}
			l.mu.Unlock()
			return http.StatusInternalServerError, latency, "unsupported region code"
		}
	}
	l.latencySum.Add(latency.Milliseconds())
	return http.StatusOK, latency, "accepted"
}

// setMode 切换健康/v42 回归故障，重置指标并预热 300 次请求供 Agent 采集证据。
func (l *lab) setMode(mode faultMode) error {
	if mode != healthy && mode != v42Regression {
		return fmt.Errorf("unknown fault mode")
	}
	l.mu.Lock()
	l.previous = l.version
	if mode == healthy {
		l.version = "v41"
	} else {
		l.version = "v42"
	}
	l.mode, l.deployedAt, l.logs = mode, time.Now().UTC(), nil
	l.mu.Unlock()
	l.requests.Store(0)
	l.failures.Store(0)
	l.latencySum.Store(0)
	for range 300 {
		l.order("SG")
	}
	return nil
}

// handler 注册探活、故障注入、幂等回滚和对 Agent 暴露的只读可观测性接口。
func (l *lab) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /api/demo/fault", l.injectFault)
	mux.HandleFunc("POST /api/demo/generate", l.generate)
	mux.HandleFunc("POST /internal/v1/rollback", l.rollback)
	mux.HandleFunc("GET /internal/v1/rollbacks/{key}", l.lookupRollback)
	mux.HandleFunc("GET /api/demo/state", l.state)
	mux.HandleFunc("GET /api/orders", l.createOrder)
	mux.HandleFunc("GET /api/observability/metrics", l.metrics)
	mux.HandleFunc("GET /api/observability/logs", l.logEvidence)
	mux.HandleFunc("GET /api/observability/deployments", l.deployments)
	mux.HandleFunc("GET /api/observability/topology", l.topology)
	return mux
}

// lookupRollback 按幂等键返回已执行回滚，供 Executor 在本地账本缺失时对账。
func (l *lab) lookupRollback(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-RelayOps-Internal-Token") != l.internalToken {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid internal token"})
		return
	}
	l.mu.RLock()
	result, ok := l.rollbacks[r.PathValue("key")]
	l.mu.RUnlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	result.Replayed = true
	writeJSON(w, http.StatusOK, result)
}

// rollback 将 order-service 从 v42 幂等回滚到 v41，是 Executor 唯一允许的副作用目标。
func (l *lab) rollback(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-RelayOps-Internal-Token") != l.internalToken {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid internal token"})
		return
	}
	key := r.Header.Get("Idempotency-Key")
	var body rollbackRequest
	if key == "" || json.NewDecoder(r.Body).Decode(&body) != nil || body.Service != "order-service" || body.Environment != "staging" || body.TargetVersion != "v41" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid rollback request"})
		return
	}
	l.mu.Lock()
	if previous, ok := l.rollbacks[key]; ok {
		previous.Replayed = true
		l.mu.Unlock()
		writeJSON(w, http.StatusOK, previous)
		return
	}
	if l.version != body.ExpectedCurrentVersion {
		current := l.version
		l.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]string{"error": "deployment version changed", "current_version": current})
		return
	}
	result := rollbackResult{Status: "rolled_back", FromVersion: l.version, TargetVersion: body.TargetVersion, ExecutedAt: time.Now().UTC()}
	l.previous, l.version, l.mode, l.deployedAt, l.logs = l.version, body.TargetVersion, healthy, result.ExecutedAt, nil
	l.rollbacks[key], l.rollbackCount = result, l.rollbackCount+1
	l.mu.Unlock()
	l.requests.Store(0)
	l.failures.Store(0)
	l.latencySum.Store(0)
	for range 300 {
		l.order("SG")
	}
	writeJSON(w, http.StatusOK, result)
}

// state 返回当前故障模式、版本和计数，便于演示控制台核对实验室状态。
func (l *lab) state(w http.ResponseWriter, _ *http.Request) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	writeJSON(w, http.StatusOK, map[string]any{"mode": l.mode, "version": l.version, "rollback_count": l.rollbackCount, "requests": l.requests.Load(), "failures": l.failures.Load()})
}

// injectFault 由演示 API 切换故障模式，用于制造可被调查的发布回归。
func (l *lab) injectFault(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Mode faultMode `json:"mode"`
	}
	if json.NewDecoder(r.Body).Decode(&body) != nil || l.setMode(body.Mode) != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "mode must be healthy or v42-regression"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"mode": body.Mode, "version": l.version, "generated_requests": 300})
}

// generate 批量打入订单流量，填充指标与日志窗口供调查 Agent 引用。
func (l *lab) generate(w http.ResponseWriter, r *http.Request) {
	count, _ := strconv.Atoi(r.URL.Query().Get("count"))
	if count < 1 || count > 5000 {
		count = 100
	}
	for range count {
		l.order("SG")
	}
	writeJSON(w, http.StatusOK, map[string]int{"generated": count})
}

// createOrder 对外模拟下单，把当前版本的延迟与失败暴露给流量探针。
func (l *lab) createOrder(w http.ResponseWriter, r *http.Request) {
	region := r.URL.Query().Get("region")
	if region == "" {
		region = "SG"
	}
	status, latency, result := l.order(region)
	time.Sleep(min(latency, 80*time.Millisecond))
	writeJSON(w, status, map[string]any{"status": result, "version": l.version, "simulated_latency_ms": latency.Milliseconds()})
}

// metrics 把错误率和延迟包装成 METRIC 证据，供调查 Agent 只读采集。
func (l *lab) metrics(w http.ResponseWriter, _ *http.Request) {
	requests, failures := l.requests.Load(), l.failures.Load()
	rate, average := 0.0, float64(0)
	if requests > 0 {
		rate = float64(failures) / float64(requests)
		average = float64(l.latencySum.Load()) / float64(requests)
	}
	l.mu.RLock()
	version, deployedAt := l.version, l.deployedAt
	l.mu.RUnlock()
	content := fmt.Sprintf("5xx rate is %.1f%% across %d requests; average simulated latency is %.0fms on %s.", rate*100, requests, average, version)
	writeJSON(w, http.StatusOK, map[string]any{"data": []any{evidence("metric:error-rate-"+version, "METRIC", "demo-prometheus", "Order request health", content, map[string]any{"requests": requests, "failures": failures, "error_rate": rate, "avg_latency_ms": average, "version": version, "deployed_at": deployedAt})}})
}

// logEvidence 把主导错误日志包装成 LOG 证据，支撑根因假设中的版本关联。
func (l *lab) logEvidence(w http.ResponseWriter, _ *http.Request) {
	l.mu.RLock()
	records, version := append([]logRecord(nil), l.logs...), l.version
	l.mu.RUnlock()
	content := "No error logs in the current observation window."
	if len(records) > 0 {
		content = fmt.Sprintf("%d errors contain 'currency resolver: unsupported region code' on %s.", len(records), version)
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": []any{evidence("log:currency-"+version, "LOG", "demo-loki", "Dominant order error", content, map[string]any{"count": len(records), "version": version})}})
}

// deployments 把最近一次版本切换包装成 DEPLOYMENT 证据，供调查对齐发布时间。
func (l *lab) deployments(w http.ResponseWriter, _ *http.Request) {
	l.mu.RLock()
	version, previous, deployedAt, mode := l.version, l.previous, l.deployedAt, l.mode
	l.mu.RUnlock()
	content := fmt.Sprintf("%s replaced %s at %s; active mode is %s.", version, previous, deployedAt.Format(time.RFC3339), mode)
	writeJSON(w, http.StatusOK, map[string]any{"data": []any{evidence("deploy:"+version, "DEPLOYMENT", "demo-deployments", "Latest order-service deployment", content, map[string]any{"from_version": previous, "to_version": version, "mode": mode})}})
}

// topology 返回稳定的依赖调用边，模拟 Trace/服务目录聚合后的只读拓扑证据。
func (l *lab) topology(w http.ResponseWriter, r *http.Request) {
	service := r.URL.Query().Get("service")
	if service == "" {
		service = "order-service"
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": []any{
		evidence("topology:"+service+"->inventory-service", "TOPOLOGY", "demo-topology",
			service+" calls inventory-service", service+" -> inventory-service: downstream timeout",
			map[string]any{"source_service": service, "target_service": "inventory-service", "relation": "calls", "latency_ms": 2200, "error_rate": 0.71, "claim_key": "dependency:inventory-service", "claim_value": "downstream timeout"}),
	}})
}

// evidence 组装调查图使用的只读证据对象，统一指标、日志和发布记录形状。
func evidence(id, sourceType, source, title, content string, attributes map[string]any) map[string]any {
	return map[string]any{"evidence_id": id, "source_type": sourceType, "source": source, "title": title, "content": content, "observed_at": time.Now().UTC(), "attributes": attributes}
}

// writeJSON 写出 demo-order 的 JSON 响应。
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// main 启动确定性下游演示服务，作为 Executor 回滚目标和 Agent 证据源。
func main() {
	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = ":8090"
	}
	slog.Info("demo order service listening", "addr", addr)
	if err := http.ListenAndServe(addr, newLab().handler()); err != nil {
		slog.Error("server stopped", "error", err)
		os.Exit(1)
	}
}
