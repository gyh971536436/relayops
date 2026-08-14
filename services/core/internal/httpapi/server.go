// server.go 注册 HTTP/WebSocket 路由，把认证请求转换为事务型领域操作；持久化统一交给 storage。
package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/relayops/relayops/services/core/internal/auth"
	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/realtime"
	"github.com/relayops/relayops/services/core/internal/storage"
	"github.com/relayops/relayops/services/core/internal/telemetry"
)

type contextKey string

const userKey contextKey = "user"
const rollbackToolName = "rollback_demo_deployment"

type Server struct {
	store          *storage.Store
	auth           *auth.Service
	hub            *realtime.Hub
	presence       *realtime.Presence
	logger         *slog.Logger
	origins        map[string]bool
	upgrader       websocket.Upgrader
	internalToken  string
	alertToken     string
	commanderID    string
	metrics        *telemetry.Metrics
	redisPinger    RedisPinger
	alertIngestion AlertIngestionOptions
}

type AlertIngestionOptions struct {
	AsyncEnabled  bool
	DefaultTenant string
	DefaultRegion string
	RawTopic      string
	InstanceID    string
}

type RedisPinger interface{ Ping(context.Context) error }

// New 组装 HTTP Server：绑定存储、鉴权、Hub、Presence 与告警入口选项。
func New(store *storage.Store, authService *auth.Service, hub *realtime.Hub, presence *realtime.Presence, redisPinger RedisPinger, internalToken, alertToken, commanderID string, logger *slog.Logger, origins []string, alertIngestion AlertIngestionOptions) *Server {
	allowed := make(map[string]bool)
	for _, origin := range origins {
		allowed[origin] = true
	}
	s := &Server{store: store, auth: authService, hub: hub, presence: presence, redisPinger: redisPinger, internalToken: internalToken, alertToken: alertToken, commanderID: commanderID, logger: logger, origins: allowed, metrics: telemetry.NewMetrics(), alertIngestion: alertIngestion}
	s.upgrader = websocket.Upgrader{ReadBufferSize: 4096, WriteBufferSize: 4096, CheckOrigin: func(r *http.Request) bool { return len(allowed) == 0 || allowed[r.Header.Get("Origin")] }}
	return s
}

// Handler 注册全部 HTTP/WebSocket 路由，并套上恢复、请求 ID、日志与 CORS 中间件。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", s.healthLive)
	mux.HandleFunc("GET /health/ready", s.healthReady)
	mux.HandleFunc("GET /metrics", s.prometheusMetrics)
	mux.HandleFunc("POST /api/v1/auth/login", s.login)
	mux.HandleFunc("POST /api/v1/auth/refresh", s.refresh)
	mux.Handle("GET /api/v1/me", s.requireAuth(http.HandlerFunc(s.me)))
	mux.Handle("GET /api/v1/incidents", s.requireAuth(http.HandlerFunc(s.listIncidents)))
	mux.Handle("POST /api/v1/incidents", s.requireAuth(http.HandlerFunc(s.createIncident)))
	mux.Handle("GET /api/v1/incidents/{incidentID}", s.requireAuth(http.HandlerFunc(s.getIncident)))
	mux.Handle("PATCH /api/v1/incidents/{incidentID}/status", s.requireAuth(http.HandlerFunc(s.transitionIncident)))
	mux.Handle("GET /api/v1/incidents/{incidentID}/events", s.requireAuth(http.HandlerFunc(s.listEvents)))
	mux.Handle("GET /api/v1/incidents/{incidentID}/alert-groups", s.requireAuth(http.HandlerFunc(s.listIncidentAlertGroups)))
	mux.Handle("GET /api/v1/incidents/{incidentID}/collaboration", s.requireAuth(http.HandlerFunc(s.getIncidentCollaboration)))
	mux.Handle("POST /api/v1/incidents/{incidentID}/participants", s.requireAuth(http.HandlerFunc(s.addIncidentParticipant)))
	mux.Handle("PATCH /api/v1/incidents/{incidentID}/participants/{userID}", s.requireAuth(http.HandlerFunc(s.updateIncidentParticipant)))
	mux.Handle("DELETE /api/v1/incidents/{incidentID}/participants/{userID}", s.requireAuth(http.HandlerFunc(s.removeIncidentParticipant)))
	mux.Handle("POST /api/v1/incidents/{incidentID}/messages", s.requireAuth(http.HandlerFunc(s.postMessage)))
	mux.Handle("POST /api/v1/incidents/{incidentID}/agent-runs", s.requireAuth(http.HandlerFunc(s.startAgentRun)))
	mux.Handle("GET /api/v1/incidents/{incidentID}/agent-runs/latest", s.requireAuth(http.HandlerFunc(s.getLatestAgentRun)))
	mux.Handle("GET /api/v1/agent-runs/{runID}/steps", s.requireAuth(http.HandlerFunc(s.listAgentSteps)))
	mux.Handle("GET /api/v1/agent-runs/{runID}/trace", s.requireAuth(http.HandlerFunc(s.listAgentTrace)))
	mux.Handle("GET /api/v1/agent-runs/{runID}/metrics-summary", s.requireAuth(http.HandlerFunc(s.agentMetricsSummary)))
	mux.Handle("POST /api/v1/agent-runs/{runID}/cancel", s.requireAuth(http.HandlerFunc(s.cancelAgentRun)))
	mux.Handle("POST /api/v1/agent-runs/{runID}/feedback", s.requireAuth(http.HandlerFunc(s.createFeedback)))
	mux.Handle("POST /api/v1/artifact-releases", s.requireAuth(http.HandlerFunc(s.createArtifactRelease)))
	mux.Handle("POST /api/v1/artifact-releases/{releaseID}/transition", s.requireAuth(http.HandlerFunc(s.transitionArtifactRelease)))
	mux.Handle("GET /api/v1/incidents/{incidentID}/remediation", s.requireAuth(http.HandlerFunc(s.getRemediation)))
	mux.Handle("POST /api/v1/approvals/{approvalID}/decision", s.requireAuth(http.HandlerFunc(s.decideApproval)))
	mux.HandleFunc("POST /internal/v1/agent-runs/{runID}/steps", s.recordAgentStep)
	mux.HandleFunc("POST /internal/v1/agent-tasks/claim", s.claimAgentTask)
	mux.HandleFunc("POST /internal/v1/agent-tasks/{taskID}/heartbeat", s.heartbeatAgentTask)
	mux.HandleFunc("POST /internal/v1/agent-tasks/{taskID}/checkpoints", s.saveAgentCheckpoint)
	mux.HandleFunc("POST /internal/v1/agent-tasks/{taskID}/complete", s.completeAgentTask)
	mux.HandleFunc("POST /internal/v1/agent-tasks/{taskID}/fail", s.failAgentTask)
	mux.HandleFunc("POST /internal/v1/tool-invocations", s.recordToolInvocation)
	mux.HandleFunc("POST /internal/v1/trace-events", s.recordTraceEvent)
	mux.HandleFunc("POST /internal/v1/model-calls", s.recordModelCall)
	mux.HandleFunc("POST /internal/v1/alerts", s.ingestAlert)
	mux.HandleFunc("POST /internal/v1/alert-events", s.ingestAlertEvent)
	mux.HandleFunc("GET /ws", s.websocket)
	return s.recover(s.requestID(s.logRequests(s.cors(mux))))
}

// createFeedback 记录 Agent Run 的人工反馈，供评测与失败分类。
func (s *Server) createFeedback(w http.ResponseWriter, r *http.Request) {
	var input domain.FeedbackInput
	if !decodeJSON(w, r, &input) {
		return
	}
	value, err := s.store.CreateFeedback(r.Context(), currentUser(r).ID, r.PathValue("runID"), input)
	if err != nil {
		writeError(w, err, "create feedback")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"data": value})
}

// listIncidentAlertGroups 列出 Incident 关联的告警分组，供作战室查看关联结果。
func (s *Server) listIncidentAlertGroups(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListIncidentAlertGroups(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "alert groups not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": items})
}

// getIncidentCollaboration 返回团队归属、参与者与 Agent 成员，供协作面板渲染。
func (s *Server) getIncidentCollaboration(w http.ResponseWriter, r *http.Request) {
	value, err := s.store.GetIncidentCollaboration(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "collaboration not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": value})
}

// addIncidentParticipant 邀请成员加入 Incident，并发布房间事件通知在线客户端。
func (s *Server) addIncidentParticipant(w http.ResponseWriter, r *http.Request) {
	var input domain.ParticipantInput
	if !decodeJSON(w, r, &input) {
		return
	}
	participant, event, err := s.store.AddParticipant(r.Context(), currentUser(r), r.PathValue("incidentID"), input)
	if err != nil {
		writeError(w, err, "participant change rejected")
		return
	}
	s.hub.Publish(event)
	writeJSON(w, http.StatusCreated, map[string]any{"data": participant})
}

// updateIncidentParticipant 变更成员角色，并发布房间事件同步授权视图。
func (s *Server) updateIncidentParticipant(w http.ResponseWriter, r *http.Request) {
	var input domain.ParticipantRoleInput
	if !decodeJSON(w, r, &input) {
		return
	}
	participant, event, err := s.store.UpdateParticipantRole(r.Context(), currentUser(r), r.PathValue("incidentID"), r.PathValue("userID"), input.Role)
	if err != nil {
		writeError(w, err, "participant role change rejected")
		return
	}
	s.hub.Publish(event)
	writeJSON(w, http.StatusOK, map[string]any{"data": participant})
}

// removeIncidentParticipant 移除成员并发布房间事件，立即收回房间访问权。
func (s *Server) removeIncidentParticipant(w http.ResponseWriter, r *http.Request) {
	event, err := s.store.RemoveParticipant(r.Context(), currentUser(r), r.PathValue("incidentID"), r.PathValue("userID"))
	if err != nil {
		writeError(w, err, "participant removal rejected")
		return
	}
	s.hub.Publish(event)
	w.WriteHeader(http.StatusNoContent)
}

// createArtifactRelease 由管理员登记候选制品，进入评测发布流水线。
func (s *Server) createArtifactRelease(w http.ResponseWriter, r *http.Request) {
	user := currentUser(r)
	if user.SystemRole != "ADMIN" {
		writeError(w, domain.ErrForbidden, "admin role required")
		return
	}
	var input domain.ArtifactReleaseInput
	if !decodeJSON(w, r, &input) {
		return
	}
	value, err := s.store.CreateArtifactRelease(r.Context(), user.ID, input)
	if err != nil {
		writeError(w, err, "create artifact release")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"data": value})
}

// transitionArtifactRelease 由管理员推进制品状态机，门禁由评测报告与审批决定。
func (s *Server) transitionArtifactRelease(w http.ResponseWriter, r *http.Request) {
	user := currentUser(r)
	if user.SystemRole != "ADMIN" {
		writeError(w, domain.ErrForbidden, "admin role required")
		return
	}
	var input domain.ArtifactTransitionInput
	if !decodeJSON(w, r, &input) {
		return
	}
	value, err := s.store.TransitionArtifactRelease(r.Context(), user.ID, r.PathValue("releaseID"), input)
	if err != nil {
		writeError(w, err, "artifact release transition rejected")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": value})
}

// recordToolInvocation 记录可审计的工具调用，并写入对应 Trace 事件。
func (s *Server) recordToolInvocation(w http.ResponseWriter, r *http.Request) {
	if !s.requireAgentToken(w, r) {
		return
	}
	var input domain.ToolInvocationInput
	if !decodeJSON(w, r, &input) {
		return
	}
	value, err := s.store.RecordToolInvocation(r.Context(), input)
	if err != nil {
		writeError(w, err, "record tool invocation")
		return
	}
	attributes, _ := json.Marshal(map[string]any{"tool_name": input.ToolName, "policy_decision": input.PolicyDecision, "latency_ms": input.LatencyMS, "error_code": input.ErrorCode})
	toolID := value.ID
	traceID := input.TraceID
	if traceID == "" {
		traceID = strings.ReplaceAll(input.RunID, "-", "")
	}
	_, created, _ := s.store.RecordTraceEvent(r.Context(), domain.TraceEventInput{TraceID: traceID, RunID: input.RunID, TaskID: &input.TaskID, EventKey: "tool." + input.InvocationKey, EventType: "TOOL_INVOCATION", AgentName: &input.AgentName, SkillID: &input.SkillID, SkillVersion: &input.SkillVersion, ToolInvocationID: &toolID, Status: input.Status, Attributes: attributes})
	if created {
		s.metrics.TraceWrite()
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": value})
}

// recordTraceEvent 接收 Agent Worker 上报的 Trace 事件，供跨服务观测关联。
func (s *Server) recordTraceEvent(w http.ResponseWriter, r *http.Request) {
	if !s.requireAgentToken(w, r) {
		return
	}
	var input domain.TraceEventInput
	if !decodeJSON(w, r, &input) {
		return
	}
	event, created, err := s.store.RecordTraceEvent(r.Context(), input)
	if err != nil {
		writeError(w, err, "record trace event")
		return
	}
	if created {
		s.metrics.TraceWrite()
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": event, "created": created})
}

// recordModelCall 记录模型调用的 token 与时延，供 Run 成本汇总。
func (s *Server) recordModelCall(w http.ResponseWriter, r *http.Request) {
	if !s.requireAgentToken(w, r) {
		return
	}
	var input domain.ModelCallInput
	if !decodeJSON(w, r, &input) {
		return
	}
	if err := s.store.RecordModelCall(r.Context(), input); err != nil {
		writeError(w, err, "record model call")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": map[string]string{"status": "recorded"}})
}

// listAgentTrace 列出 Run 的 Trace 事件，供前端时间线展示。
func (s *Server) listAgentTrace(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListTrace(r.Context(), currentUser(r).ID, r.PathValue("runID"))
	if err != nil {
		writeError(w, err, "trace not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": items})
}

// agentMetricsSummary 返回 Run 的工具/token/时延汇总，供成本与质量看板。
func (s *Server) agentMetricsSummary(w http.ResponseWriter, r *http.Request) {
	item, err := s.store.AgentMetricsSummary(r.Context(), currentUser(r).ID, r.PathValue("runID"))
	if err != nil {
		writeError(w, err, "metrics not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": item})
}

// prometheusMetrics 输出进程内 HTTP 指标与存储快照，供 Prometheus 抓取。
func (s *Server) prometheusMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	snapshot, _ := s.store.PrometheusSnapshot(r.Context())
	_, _ = w.Write([]byte(s.metrics.Prometheus() + snapshot))
}

// ingestAlert 接收旧 Webhook 告警：异步入队或同步摄入并发布房间事件。
func (s *Server) ingestAlert(w http.ResponseWriter, r *http.Request) {
	if !validToken(r.Header.Get("X-RelayOps-Alert-Token"), s.alertToken) {
		writeError(w, domain.ErrUnauthorized, "invalid alert webhook token")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, domain.MaxAlertPayloadBytes)
	var input domain.AlertInput
	if !decodeJSON(w, r, &input) {
		return
	}
	if s.alertIngestion.AsyncEnabled {
		envelope := domain.LegacyAlertEnvelope(input, s.alertIngestion.DefaultTenant, s.alertIngestion.DefaultRegion, time.Now())
		receipt, err := s.store.AcceptAlertEvent(r.Context(), envelope, s.alertIngestion.RawTopic)
		if err != nil {
			writeError(w, err, "accept alert event")
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"data": receipt})
		return
	}
	result, err := s.store.IngestAlertForTenant(r.Context(), s.commanderID, s.alertIngestion.DefaultTenant, input)
	if err != nil {
		writeError(w, err, "ingest alert")
		return
	}
	for _, event := range result.Events {
		s.hub.Publish(event)
	}
	status := http.StatusOK
	if result.CreatedIncident {
		status = http.StatusCreated
	}
	writeJSON(w, status, map[string]any{"data": result})
}

// ingestAlertEvent 接收 V1 告警信封并写入 Outbox，由 alert-consumer 异步标准化与投影。
func (s *Server) ingestAlertEvent(w http.ResponseWriter, r *http.Request) {
	if !validToken(r.Header.Get("X-RelayOps-Alert-Token"), s.alertToken) {
		writeError(w, domain.ErrUnauthorized, "invalid alert webhook token")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, domain.MaxAlertPayloadBytes)
	var input domain.AlertEnvelopeV1
	if !decodeJSON(w, r, &input) {
		return
	}
	receipt, err := s.store.AcceptAlertEvent(r.Context(), input, s.alertIngestion.RawTopic)
	if err != nil {
		writeError(w, err, "accept alert event")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"data": receipt})
}

// startAgentRun 为 Incident 创建持久化 Agent Task，并发布房间事件通知前端。
func (s *Server) startAgentRun(w http.ResponseWriter, r *http.Request) {
	if !canRespond(currentUser(r).SystemRole) {
		writeError(w, domain.ErrForbidden, "responder role required")
		return
	}
	run, _, event, err := s.store.CreateAgentRun(r.Context(), currentUser(r).ID, r.PathValue("incidentID"), 30*time.Second)
	if err != nil {
		writeError(w, err, "cannot start agent run")
		return
	}
	s.hub.Publish(event)
	writeJSON(w, http.StatusAccepted, map[string]any{"data": run})
}

// cancelAgentRun 取消进行中的 Agent Run，并发布房间事件。
func (s *Server) cancelAgentRun(w http.ResponseWriter, r *http.Request) {
	if !canRespond(currentUser(r).SystemRole) {
		writeError(w, domain.ErrForbidden, "responder role required")
		return
	}
	event, err := s.store.CancelAgentRun(r.Context(), currentUser(r).ID, r.PathValue("runID"))
	if err != nil {
		writeError(w, err, "cannot cancel agent run")
		return
	}
	s.hub.Publish(event)
	writeJSON(w, http.StatusOK, map[string]any{"data": map[string]string{"status": "CANCELLED"}})
}

// requireAgentToken 校验内部 Worker Token，保护 Agent 回调与任务接口。
func (s *Server) requireAgentToken(w http.ResponseWriter, r *http.Request) bool {
	if validToken(r.Header.Get("X-RelayOps-Internal-Token"), s.internalToken) {
		return true
	}
	writeError(w, domain.ErrUnauthorized, "invalid agent worker token")
	return false
}

// claimAgentTask Worker 领取带 Lease 的 Agent Task；无任务时返回 204。
func (s *Server) claimAgentTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireAgentToken(w, r) {
		return
	}
	var input domain.AgentTaskClaimInput
	if !decodeJSON(w, r, &input) {
		return
	}
	lease, err := s.store.ClaimAgentTask(r.Context(), input)
	if errors.Is(err, domain.ErrNotFound) {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err != nil {
		writeError(w, err, "claim agent task")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": lease})
}

// heartbeatAgentTask 续期 Task Lease 并校验 fencing token，防止过期 Worker 继续写。
func (s *Server) heartbeatAgentTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireAgentToken(w, r) {
		return
	}
	var input domain.AgentTaskHeartbeatInput
	if !decodeJSON(w, r, &input) {
		return
	}
	task, err := s.store.HeartbeatAgentTask(r.Context(), r.PathValue("taskID"), input)
	if err != nil {
		writeError(w, err, "heartbeat agent task")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": task})
}

// saveAgentCheckpoint 持久化图状态检查点，并写入 CHECKPOINT Trace。
func (s *Server) saveAgentCheckpoint(w http.ResponseWriter, r *http.Request) {
	if !s.requireAgentToken(w, r) {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, (1<<20)+(16<<10))
	var input domain.AgentCheckpointInput
	if !decodeJSON(w, r, &input) {
		return
	}
	checkpoint, created, err := s.store.SaveAgentCheckpoint(r.Context(), r.PathValue("taskID"), input)
	if err != nil {
		writeError(w, err, "save agent checkpoint")
		return
	}
	attributes, _ := json.Marshal(map[string]any{"stage": input.Stage, "state_sha256": checkpoint.StateSHA256, "graph_version": input.GraphVersion})
	stage := input.Stage
	eventKey := "checkpoint." + input.Stage
	_, traceCreated, _ := s.store.RecordTraceEvent(r.Context(), domain.TraceEventInput{TraceID: strings.ReplaceAll(checkpoint.AgentRunID, "-", ""), RunID: checkpoint.AgentRunID, TaskID: &checkpoint.TaskID, EventKey: eventKey, EventType: "CHECKPOINT", Stage: &stage, SkillID: input.SkillID, SkillVersion: input.SkillVersion, CheckpointID: &checkpoint.ID, Status: "SUCCEEDED", Attributes: attributes})
	if traceCreated {
		s.metrics.TraceWrite()
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": checkpoint, "created": created})
}

// completeAgentTask 将 Task 标记成功，结束本次 Agent 执行。
func (s *Server) completeAgentTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireAgentToken(w, r) {
		return
	}
	var input domain.AgentTaskCompleteInput
	if !decodeJSON(w, r, &input) {
		return
	}
	if err := s.store.CompleteAgentTask(r.Context(), r.PathValue("taskID"), input); err != nil {
		writeError(w, err, "complete agent task")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": map[string]string{"status": "SUCCEEDED"}})
}

// failAgentTask 将 Task 标记失败或重试，必要时发布房间事件。
func (s *Server) failAgentTask(w http.ResponseWriter, r *http.Request) {
	if !s.requireAgentToken(w, r) {
		return
	}
	var input domain.AgentTaskFailInput
	if !decodeJSON(w, r, &input) {
		return
	}
	event, err := s.store.FailAgentTask(r.Context(), r.PathValue("taskID"), input)
	if err != nil {
		writeError(w, err, "fail agent task")
		return
	}
	if event != nil {
		s.hub.Publish(*event)
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": map[string]bool{"retrying": event == nil}})
}

// getLatestAgentRun 返回 Incident 最近一次 Agent Run，供前端恢复进度。
func (s *Server) getLatestAgentRun(w http.ResponseWriter, r *http.Request) {
	run, err := s.store.GetLatestAgentRun(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "agent run not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": run})
}

// listAgentSteps 列出 Run 的步骤时间线。
func (s *Server) listAgentSteps(w http.ResponseWriter, r *http.Request) {
	steps, err := s.store.ListAgentSteps(r.Context(), currentUser(r).ID, r.PathValue("runID"))
	if err != nil {
		writeError(w, err, "list agent steps")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": steps})
}

// recordAgentStep 接收 Runtime 步骤回调：落库、写 Trace、必要时创建修复提案。
func (s *Server) recordAgentStep(w http.ResponseWriter, r *http.Request) {
	if !validToken(r.Header.Get("X-RelayOps-Internal-Token"), s.internalToken) {
		writeError(w, domain.ErrUnauthorized, "invalid internal token")
		return
	}
	var input domain.AgentStepInput
	if !decodeJSON(w, r, &input) {
		return
	}
	step, event, created, err := s.store.RecordAgentStep(r.Context(), r.PathValue("runID"), input)
	if err != nil {
		writeError(w, err, "record agent step")
		return
	}
	if created {
		traceAttributes := map[string]any{"step_key": input.StepKey, "step_type": input.StepType, "summary": input.Summary}
		// Agent Harness 只在 output 中携带稳定哈希和 span 元数据；不把原始 Prompt、参数或日志写入 Trace。
		var traceMeta struct {
			TraceID      string `json:"trace_id"`
			SpanID       string `json:"span_id"`
			ParentSpanID string `json:"parent_span_id"`
			InputSHA256  string `json:"input_sha256"`
			OutputSHA256 string `json:"output_sha256"`
			Trace        *struct {
				TraceID      string `json:"trace_id"`
				SpanID       string `json:"span_id"`
				ParentSpanID string `json:"parent_span_id"`
				InputSHA256  string `json:"input_sha256"`
				OutputSHA256 string `json:"output_sha256"`
			} `json:"trace,omitempty"`
		}
		if err := json.Unmarshal(input.Output, &traceMeta); err == nil && traceMeta.SpanID == "" && traceMeta.Trace != nil {
			traceMeta.TraceID, traceMeta.SpanID, traceMeta.ParentSpanID = traceMeta.Trace.TraceID, traceMeta.Trace.SpanID, traceMeta.Trace.ParentSpanID
			traceMeta.InputSHA256, traceMeta.OutputSHA256 = traceMeta.Trace.InputSHA256, traceMeta.Trace.OutputSHA256
		}
		if traceMeta.SpanID != "" {
			traceAttributes["trace"] = map[string]any{
				"trace_id": traceMeta.TraceID, "span_id": traceMeta.SpanID,
				"parent_span_id": traceMeta.ParentSpanID, "input_sha256": traceMeta.InputSHA256,
				"output_sha256": traceMeta.OutputSHA256,
			}
		}
		attributes, _ := json.Marshal(traceAttributes)
		stage := input.StepType
		traceID := strings.ReplaceAll(r.PathValue("runID"), "-", "")
		if traceMeta.TraceID != "" {
			traceID = traceMeta.TraceID
		}
		var contentSHA *string
		if traceMeta.OutputSHA256 != "" {
			contentSHA = &traceMeta.OutputSHA256
		}
		_, traceCreated, _ := s.store.RecordTraceEvent(r.Context(), domain.TraceEventInput{TraceID: traceID, RunID: r.PathValue("runID"), EventKey: "step." + input.StepKey, EventType: "AGENT_STEP", Stage: &stage, AgentName: &input.AgentName, Status: input.Status, Attributes: attributes, ContentSHA256: contentSHA, OccurredAt: input.OccurredAt})
		if traceCreated {
			s.metrics.TraceWrite()
		}
		s.hub.Publish(event)
		if input.StepType == "DIAGNOSIS" && input.Status == "SUCCEEDED" && proposesRollback(input.Output) {
			_, events, proposalCreated, proposalErr := s.store.CreateRemediationProposal(r.Context(), r.PathValue("runID"))
			if proposalErr != nil {
				s.logger.Error("create remediation proposal", "run_id", r.PathValue("runID"), "error", proposalErr)
			}
			if proposalCreated {
				for _, proposalEvent := range events {
					s.hub.Publish(proposalEvent)
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": step})
}

// proposesRollback 检查诊断输出是否提议回滚工具，用于自动创建修复提案。
func proposesRollback(output json.RawMessage) bool {
	var diagnosis struct {
		ProposedTool string `json:"proposed_tool"`
	}
	return json.Unmarshal(output, &diagnosis) == nil && diagnosis.ProposedTool == rollbackToolName
}

// validToken 以恒定时间比较 Token，避免时序侧信道。
func validToken(provided, expected string) bool {
	left, right := []byte(provided), []byte(expected)
	return len(left) > 0 && len(right) > 0 && len(left) == len(right) && subtle.ConstantTimeCompare(left, right) == 1
}

// canRespond 判断角色是否可写 Incident/Agent，只读观察者不走变更接口。
func canRespond(role string) bool {
	return role == "RESPONDER" || role == "APPROVER" || role == "ADMIN"
}

// getRemediation 返回 Incident 最近一次修复提案与审批状态。
func (s *Server) getRemediation(w http.ResponseWriter, r *http.Request) {
	value, err := s.store.GetLatestRemediation(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "remediation not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": value})
}

// decideApproval 提交审批决定并发布房间事件；通过后由执行 Worker 真正跑工具。
func (s *Server) decideApproval(w http.ResponseWriter, r *http.Request) {
	var input domain.ApprovalDecisionInput
	if !decodeJSON(w, r, &input) {
		return
	}
	value, events, err := s.store.DecideApproval(r.Context(), currentUser(r).ID, r.PathValue("approvalID"), input)
	if err != nil {
		writeError(w, err, "approval decision rejected")
		return
	}
	for _, event := range events {
		s.hub.Publish(event)
	}
	if value.Approval.Status == "REJECTED" {
		writeJSON(w, http.StatusOK, map[string]any{"data": value})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"data": value})
}

// healthLive 进程存活探针，不检查依赖。
func (s *Server) healthLive(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// healthReady 就绪探针：PostgreSQL 与 Redis 均可达才对外接流量。
func (s *Server) healthReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	checks := map[string]string{"database": "ok"}
	if err := s.store.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "checks": map[string]string{"database": "failed"}})
		return
	}
	if s.redisPinger != nil {
		if err := s.redisPinger.Ping(ctx); err != nil {
			checks["redis"] = "failed"
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "not_ready", "checks": checks})
			return
		}
		checks["redis"] = "ok"
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready", "checks": checks})
}

// login 校验邮箱密码并返回 Access/Refresh Token。
func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if !decodeJSON(w, r, &in) {
		return
	}
	tokens, err := s.auth.Login(r.Context(), in.Email, in.Password)
	if err != nil {
		writeError(w, err, "invalid email or password")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": tokens})
}

// refresh 轮换 Refresh Token 并签发新的 Access Token。
func (s *Server) refresh(w http.ResponseWriter, r *http.Request) {
	var in struct {
		RefreshToken string `json:"refresh_token"`
	}
	if !decodeJSON(w, r, &in) {
		return
	}
	tokens, err := s.auth.Refresh(r.Context(), in.RefreshToken)
	if err != nil {
		writeError(w, err, "invalid refresh token")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": tokens})
}

// me 返回当前鉴权用户资料。
func (s *Server) me(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"data": currentUser(r)})
}

// listIncidents 列出当前用户可见的 Incident。
func (s *Server) listIncidents(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.store.ListIncidents(r.Context(), currentUser(r).ID, limit)
	if err != nil {
		writeError(w, err, "list incidents")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": items})
}

// getIncident 按 ID 读取单个 Incident。
func (s *Server) getIncident(w http.ResponseWriter, r *http.Request) {
	item, err := s.store.GetIncident(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "incident not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": item})
}

// createIncident 创建 Incident 并发布房间事件，作为作战室入口。
func (s *Server) createIncident(w http.ResponseWriter, r *http.Request) {
	if !canRespond(currentUser(r).SystemRole) {
		writeError(w, domain.ErrForbidden, "responder role required")
		return
	}
	var in domain.CreateIncidentInput
	if !decodeJSON(w, r, &in) {
		return
	}
	item, events, err := s.store.CreateIncident(r.Context(), currentUser(r).ID, in)
	if err != nil {
		writeError(w, err, "create incident")
		return
	}
	for _, event := range events {
		s.hub.Publish(event)
	}
	writeJSON(w, http.StatusCreated, map[string]any{"data": item})
}

// transitionIncident 按乐观锁推进 Incident 状态机，并发布房间事件。
func (s *Server) transitionIncident(w http.ResponseWriter, r *http.Request) {
	if !canRespond(currentUser(r).SystemRole) {
		writeError(w, domain.ErrForbidden, "responder role required")
		return
	}
	var in struct {
		TargetStatus    string `json:"target_status"`
		ExpectedVersion int64  `json:"expected_version"`
	}
	if !decodeJSON(w, r, &in) {
		return
	}
	item, event, err := s.store.TransitionIncident(r.Context(), currentUser(r).ID, r.PathValue("incidentID"), in.TargetStatus, in.ExpectedVersion)
	if err != nil {
		writeError(w, err, "invalid or stale state transition")
		return
	}
	s.hub.Publish(event)
	writeJSON(w, http.StatusOK, map[string]any{"data": item})
}

// listEvents 按 room_seq 游标分页读取房间事件，供前端补放与重连。
func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	incident, err := s.store.GetIncident(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "incident not found")
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit < 1 || limit > 100 {
		limit = 100
	}
	events, err := s.store.ListEvents(r.Context(), currentUser(r).ID, incident.RoomID, after, limit)
	if err != nil {
		writeError(w, err, "list events")
		return
	}
	next := after
	if len(events) > 0 {
		next = events[len(events)-1].RoomSeq
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": events, "page": map[string]any{"after_seq": after, "next_after_seq": next, "has_more": len(events) == limit}})
}

// postMessage 向房间追加人类消息（幂等），新消息发布到 Hub。
func (s *Server) postMessage(w http.ResponseWriter, r *http.Request) {
	if !canRespond(currentUser(r).SystemRole) {
		writeError(w, domain.ErrForbidden, "responder role required")
		return
	}
	incident, err := s.store.GetIncident(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "incident not found")
		return
	}
	var in domain.MessageInput
	if !decodeJSON(w, r, &in) {
		return
	}
	event, created, err := s.store.AppendMessage(r.Context(), currentUser(r).ID, incident.RoomID, in)
	if err != nil {
		writeError(w, err, "post message")
		return
	}
	if created {
		s.hub.Publish(event)
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, map[string]any{"data": event, "created": created})
}

// websocket 鉴权后升级为房间实时连接：订阅 Hub、维护 Presence，并驱动读写协程。
func (s *Server) websocket(w http.ResponseWriter, r *http.Request) {
	user, err := s.auth.ParseAccessToken(r.URL.Query().Get("token"))
	if err != nil {
		writeError(w, err, "invalid access token")
		return
	}
	roomID := r.URL.Query().Get("room_id")
	if _, err = uuid.Parse(roomID); err != nil {
		writeError(w, domain.ErrInvalid, "invalid room_id")
		return
	}
	allowed, err := s.store.CanAccessRoom(r.Context(), user.ID, roomID)
	if err != nil || !allowed {
		writeError(w, domain.ErrForbidden, "room access denied")
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	sub := s.hub.Subscribe(roomID)
	defer s.hub.Unsubscribe(sub)
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	_ = s.presence.Put(r.Context(), realtime.PresenceRecord{UserID: user.ID, ConnectionID: sub.ID, GatewayID: s.alertIngestion.InstanceID, Epoch: time.Now().UnixNano()})
	defer s.presence.Remove(context.Background(), user.ID, sub.ID)
	conn.SetReadLimit(8 << 10)
	_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return s.presence.Renew(context.Background(), user.ID, sub.ID)
	})
	writeDone := make(chan struct{})
	go s.writeSocket(conn, sub, after, writeDone)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for {
			if _, _, readErr := conn.ReadMessage(); readErr != nil {
				return
			}
		}
	}()
	select {
	case <-readDone:
		sub.Close()
		<-writeDone
	case <-writeDone:
		// 队列满或写超时后主动关闭网络连接，使读协程立即退出，而不是等 60 秒读超时。
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "slow consumer; reconnect with cursor"), time.Now().Add(time.Second))
		_ = conn.Close()
		<-readDone
	}
}

// writeSocket 把 Hub 事件与心跳 Ping 写入 WebSocket；慢客户端会被上游踢掉。
func (s *Server) writeSocket(conn *websocket.Conn, sub *realtime.Subscription, last int64, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	delivery := newSocketDelivery(last, 512)
	// send 经去重窗口过滤后写入一帧房间事件。
	send := func(e domain.RoomEvent) error {
		if !delivery.Accept(e) {
			return nil
		}
		if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		if err := conn.WriteJSON(e); err != nil {
			return err
		}
		return nil
	}
	for {
		select {
		case e := <-sub.Events:
			if send(e) != nil {
				return
			}
		case <-ticker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if conn.WriteMessage(websocket.PingMessage, nil) != nil {
				return
			}
		case <-sub.Done:
			return
		}
	}
}

// socketDelivery 只过滤连接建立前的历史和近期重复 ID，不按“最后最大序号”丢弃事件。
// 多实例发布可能短暂乱序；seq=12 先于 seq=11 到达时，两条都必须交给前端排序。
type socketDelivery struct {
	floor int64
	limit int
	seen  map[string]struct{}
	order []string
}

// newSocketDelivery 创建按序号下限与近期 ID 去重的投递窗口，容忍多实例短暂乱序。
func newSocketDelivery(floor int64, limit int) *socketDelivery {
	return &socketDelivery{floor: floor, limit: limit, seen: make(map[string]struct{}), order: make([]string, 0, limit)}
}

// Accept 决定是否把事件写入套接字：丢掉历史与重复 ID，保留乱序到达的新序号。
func (d *socketDelivery) Accept(event domain.RoomEvent) bool {
	if event.RoomSeq <= d.floor {
		return false
	}
	if event.ID == "" {
		return true
	}
	if _, exists := d.seen[event.ID]; exists {
		return false
	}
	d.seen[event.ID] = struct{}{}
	d.order = append(d.order, event.ID)
	if len(d.order) > d.limit {
		delete(d.seen, d.order[0])
		d.order = d.order[1:]
	}
	return true
}

// requireAuth 解析 Bearer Access Token 并把用户放入 context，保护需登录的 API。
func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Fields(r.Header.Get("Authorization"))
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			writeError(w, domain.ErrUnauthorized, "missing access token")
			return
		}
		user, err := s.auth.ParseAccessToken(parts[1])
		if err != nil {
			writeError(w, err, "invalid access token")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey, user)))
	})
}

// currentUser 从请求 context 取出已鉴权用户。
func currentUser(r *http.Request) domain.User { return r.Context().Value(userKey).(domain.User) }

// decodeJSON 解码唯一 JSON 对象并拒绝未知字段，统一入口校验。
func decodeJSON(w http.ResponseWriter, r *http.Request, target any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		writeError(w, domain.ErrInvalid, "invalid JSON body")
		return false
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		writeError(w, domain.ErrInvalid, "JSON body must contain exactly one value")
		return false
	}
	return true
}

// writeJSON 以 JSON 写出成功响应。
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

// writeError 把领域错误映射为 HTTP 状态码与稳定错误码。
func writeError(w http.ResponseWriter, err error, message string) {
	status := http.StatusInternalServerError
	code := "INTERNAL"
	switch {
	case errors.Is(err, domain.ErrInvalid):
		status = http.StatusBadRequest
		code = "VALIDATION"
	case errors.Is(err, domain.ErrUnauthorized):
		status = http.StatusUnauthorized
		code = "UNAUTHORIZED"
	case errors.Is(err, domain.ErrForbidden):
		status = http.StatusForbidden
		code = "FORBIDDEN"
	case errors.Is(err, domain.ErrNotFound):
		status = http.StatusNotFound
		code = "NOT_FOUND"
	case errors.Is(err, domain.ErrConflict):
		status = http.StatusConflict
		code = "CONFLICT"
	case errors.Is(err, domain.ErrOverloaded):
		status = http.StatusTooManyRequests
		code = "OVERLOADED"
		w.Header().Set("Retry-After", "5")
	}
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

// cors 按白名单回写跨域头，并短路 OPTIONS 预检。
func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if s.origins[origin] {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, OPTIONS")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requestID 分配请求 ID 与 Trace ID，并写入响应头供下游关联。
func (s *Server) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = uuid.NewString()
		}
		traceID := ""
		parts := strings.Split(r.Header.Get("traceparent"), "-")
		if len(parts) == 4 && telemetry.ValidTraceID(parts[1]) {
			traceID = parts[1]
		}
		if traceID == "" && telemetry.ValidTraceID(r.Header.Get("X-Trace-ID")) {
			traceID = r.Header.Get("X-Trace-ID")
		}
		if traceID == "" {
			traceID = telemetry.NewTraceID()
		}
		w.Header().Set("X-Request-ID", id)
		w.Header().Set("traceparent", telemetry.Traceparent(traceID))
		ctx := context.WithValue(r.Context(), contextKey("request_id"), id)
		next.ServeHTTP(w, r.WithContext(telemetry.Context(ctx, traceID)))
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

// WriteHeader 捕获首次状态码，供访问日志与指标使用。
func (w *statusWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// Write 在隐式 200 时补记状态码，再写出响应体。
func (w *statusWriter) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}

// logRequests 记录非 WebSocket 请求的时延与指标，并尽力导出 OTLP Span。
func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		if r.URL.Path == "/ws" {
			next.ServeHTTP(w, r)
			return
		}
		capture := &statusWriter{ResponseWriter: w}
		next.ServeHTTP(capture, r)
		status := capture.status
		if status == 0 {
			status = http.StatusOK
		}
		route := r.Pattern
		if route == "" {
			route = r.URL.Path
		}
		finished := time.Now()
		s.metrics.ObserveHTTP(r.Method, route, status, finished.Sub(start))
		s.metrics.ExportHTTPSpan(r.Context(), r.Method, route, status, start, finished)
		s.logger.Info("http request", "method", r.Method, "path", r.URL.Path, "duration", time.Since(start))
	})
}

// recover 捕获 handler panic，避免单个请求打垮整个 HTTP 进程。
func (s *Server) recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if value := recover(); value != nil {
				s.logger.Error("panic recovered", "error", value)
				writeError(w, errors.New("panic"), "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}
