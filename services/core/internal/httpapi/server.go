package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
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
)

type contextKey string

const userKey contextKey = "user"

type Server struct {
	store    *storage.Store
	auth     *auth.Service
	hub      *realtime.Hub
	presence *realtime.Presence
	logger   *slog.Logger
	origins  map[string]bool
	upgrader websocket.Upgrader
	agent    interface {
		Start(context.Context, domain.AgentRun, domain.Incident) error
		Verify(context.Context, domain.AgentRun, domain.Incident, string) error
	}
	executor interface {
		Execute(context.Context, domain.ExecuteToolRequest) (domain.ExecuteToolResult, error)
	}
	internalToken string
}

func New(store *storage.Store, authService *auth.Service, hub *realtime.Hub, presence *realtime.Presence, agent interface {
	Start(context.Context, domain.AgentRun, domain.Incident) error
	Verify(context.Context, domain.AgentRun, domain.Incident, string) error
}, executor interface {
	Execute(context.Context, domain.ExecuteToolRequest) (domain.ExecuteToolResult, error)
}, internalToken string, logger *slog.Logger, origins []string) *Server {
	allowed := make(map[string]bool)
	for _, origin := range origins {
		allowed[origin] = true
	}
	s := &Server{store: store, auth: authService, hub: hub, presence: presence, agent: agent, executor: executor, internalToken: internalToken, logger: logger, origins: allowed}
	s.upgrader = websocket.Upgrader{ReadBufferSize: 4096, WriteBufferSize: 4096, CheckOrigin: func(r *http.Request) bool { return len(allowed) == 0 || allowed[r.Header.Get("Origin")] }}
	return s
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", s.healthLive)
	mux.HandleFunc("GET /health/ready", s.healthReady)
	mux.HandleFunc("POST /api/v1/auth/login", s.login)
	mux.HandleFunc("POST /api/v1/auth/refresh", s.refresh)
	mux.Handle("GET /api/v1/me", s.requireAuth(http.HandlerFunc(s.me)))
	mux.Handle("GET /api/v1/incidents", s.requireAuth(http.HandlerFunc(s.listIncidents)))
	mux.Handle("POST /api/v1/incidents", s.requireAuth(http.HandlerFunc(s.createIncident)))
	mux.Handle("GET /api/v1/incidents/{incidentID}", s.requireAuth(http.HandlerFunc(s.getIncident)))
	mux.Handle("PATCH /api/v1/incidents/{incidentID}/status", s.requireAuth(http.HandlerFunc(s.transitionIncident)))
	mux.Handle("GET /api/v1/incidents/{incidentID}/events", s.requireAuth(http.HandlerFunc(s.listEvents)))
	mux.Handle("POST /api/v1/incidents/{incidentID}/messages", s.requireAuth(http.HandlerFunc(s.postMessage)))
	mux.Handle("POST /api/v1/incidents/{incidentID}/agent-runs", s.requireAuth(http.HandlerFunc(s.startAgentRun)))
	mux.Handle("GET /api/v1/incidents/{incidentID}/agent-runs/latest", s.requireAuth(http.HandlerFunc(s.getLatestAgentRun)))
	mux.Handle("GET /api/v1/agent-runs/{runID}/steps", s.requireAuth(http.HandlerFunc(s.listAgentSteps)))
	mux.Handle("GET /api/v1/incidents/{incidentID}/remediation", s.requireAuth(http.HandlerFunc(s.getRemediation)))
	mux.Handle("POST /api/v1/approvals/{approvalID}/decision", s.requireAuth(http.HandlerFunc(s.decideApproval)))
	mux.HandleFunc("POST /internal/v1/agent-runs/{runID}/steps", s.recordAgentStep)
	mux.HandleFunc("GET /ws", s.websocket)
	return s.recover(s.requestID(s.logRequests(s.cors(mux))))
}

func (s *Server) startAgentRun(w http.ResponseWriter, r *http.Request) {
	run, incident, event, err := s.store.CreateAgentRun(r.Context(), currentUser(r).ID, r.PathValue("incidentID"), 30*time.Second)
	if err != nil {
		writeError(w, err, "cannot start agent run")
		return
	}
	s.hub.Publish(event)
	if s.agent == nil {
		failed, failErr := s.store.FailAgentRun(r.Context(), run.ID, errors.New("agent runtime not configured"))
		if failErr == nil {
			s.hub.Publish(failed)
		}
		writeError(w, errors.New("agent runtime not configured"), "agent runtime unavailable")
		return
	}
	if err = s.agent.Start(r.Context(), run, incident); err != nil {
		failed, failErr := s.store.FailAgentRun(r.Context(), run.ID, err)
		if failErr == nil {
			s.hub.Publish(failed)
		}
		writeError(w, err, "agent runtime unavailable")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"data": run})
}

func (s *Server) getLatestAgentRun(w http.ResponseWriter, r *http.Request) {
	run, err := s.store.GetLatestAgentRun(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "agent run not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": run})
}

func (s *Server) listAgentSteps(w http.ResponseWriter, r *http.Request) {
	steps, err := s.store.ListAgentSteps(r.Context(), currentUser(r).ID, r.PathValue("runID"))
	if err != nil {
		writeError(w, err, "list agent steps")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": steps})
}

func (s *Server) recordAgentStep(w http.ResponseWriter, r *http.Request) {
	provided := []byte(r.Header.Get("X-RelayOps-Internal-Token"))
	expected := []byte(s.internalToken)
	if len(provided) != len(expected) || subtle.ConstantTimeCompare(provided, expected) != 1 {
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
		s.hub.Publish(event)
		if input.StepType == "DIAGNOSIS" && (input.Status == "SUCCEEDED" || input.Status == "PARTIAL") {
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

func (s *Server) getRemediation(w http.ResponseWriter, r *http.Request) {
	value, err := s.store.GetLatestRemediation(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "remediation not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": value})
}

func (s *Server) decideApproval(w http.ResponseWriter, r *http.Request) {
	var input domain.ApprovalDecisionInput
	if !decodeJSON(w, r, &input) {
		return
	}
	value, event, err := s.store.DecideApproval(r.Context(), currentUser(r).ID, r.PathValue("approvalID"), input)
	if err != nil {
		writeError(w, err, "approval decision rejected")
		return
	}
	s.hub.Publish(event)
	if value.Approval.Status == "REJECTED" {
		writeJSON(w, http.StatusOK, map[string]any{"data": value})
		return
	}
	if s.executor == nil {
		writeError(w, errors.New("executor not configured"), "executor unavailable")
		return
	}
	if err = s.store.MarkToolRunning(r.Context(), value.ToolCall.ID); err != nil {
		writeError(w, err, "tool call transition failed")
		return
	}
	result, executeErr := s.executor.Execute(r.Context(), domain.ExecuteToolRequest{ToolCallID: value.ToolCall.ID, ToolName: value.ToolCall.ToolName, Arguments: value.ToolCall.Arguments, IdempotencyKey: value.ToolCall.IdempotencyKey})
	completionEvent, completeErr := s.store.CompleteTool(r.Context(), value.ToolCall.ID, result, executeErr)
	if completeErr != nil {
		writeError(w, completeErr, "persist execution result")
		return
	}
	s.hub.Publish(completionEvent)
	if executeErr != nil {
		writeError(w, executeErr, "tool execution failed")
		return
	}
	run, incident, err := s.store.GetAgentRunAndIncident(r.Context(), value.ToolCall.AgentRunID)
	if err == nil && s.agent != nil {
		err = s.agent.Verify(r.Context(), run, incident, value.ToolCall.ID)
	}
	if err != nil {
		s.logger.Error("start recovery verification", "tool_call_id", value.ToolCall.ID, "error", err)
	}
	updated, getErr := s.store.GetLatestRemediation(r.Context(), currentUser(r).ID, value.ToolCall.IncidentID)
	if getErr == nil {
		value = updated
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": value})
}

func (s *Server) healthLive(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
func (s *Server) healthReady(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		writeError(w, domain.ErrConflict, "database not ready")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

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
func (s *Server) me(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"data": currentUser(r)})
}

func (s *Server) listIncidents(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	items, err := s.store.ListIncidents(r.Context(), currentUser(r).ID, limit)
	if err != nil {
		writeError(w, err, "list incidents")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": items})
}
func (s *Server) getIncident(w http.ResponseWriter, r *http.Request) {
	item, err := s.store.GetIncident(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "incident not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": item})
}
func (s *Server) createIncident(w http.ResponseWriter, r *http.Request) {
	var in domain.CreateIncidentInput
	if !decodeJSON(w, r, &in) {
		return
	}
	item, event, err := s.store.CreateIncident(r.Context(), currentUser(r).ID, in)
	if err != nil {
		writeError(w, err, "create incident")
		return
	}
	s.hub.Publish(event)
	writeJSON(w, http.StatusCreated, map[string]any{"data": item})
}
func (s *Server) transitionIncident(w http.ResponseWriter, r *http.Request) {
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
func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	incident, err := s.store.GetIncident(r.Context(), currentUser(r).ID, r.PathValue("incidentID"))
	if err != nil {
		writeError(w, err, "incident not found")
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	events, err := s.store.ListEvents(r.Context(), currentUser(r).ID, incident.RoomID, after, limit)
	if err != nil {
		writeError(w, err, "list events")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": events})
}
func (s *Server) postMessage(w http.ResponseWriter, r *http.Request) {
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
	initial := make([]domain.RoomEvent, 0)
	cursor := after
	for len(initial) < 1000 {
		batch, listErr := s.store.ListEvents(r.Context(), user.ID, roomID, cursor, 100)
		if listErr != nil {
			writeError(w, listErr, "load backlog")
			return
		}
		initial = append(initial, batch...)
		if len(batch) < 100 {
			break
		}
		cursor = batch[len(batch)-1].RoomSeq
	}
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	_ = s.presence.Put(r.Context(), realtime.PresenceRecord{UserID: user.ID, ConnectionID: sub.ID, GatewayID: "core-1", Epoch: time.Now().UnixNano()})
	defer s.presence.Remove(context.Background(), user.ID, sub.ID)
	conn.SetReadLimit(8 << 10)
	_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error {
		_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		return s.presence.Renew(context.Background(), user.ID, sub.ID)
	})
	writeDone := make(chan struct{})
	go s.writeSocket(conn, sub, initial, after, writeDone)
	for {
		if _, _, err = conn.ReadMessage(); err != nil {
			break
		}
	}
	sub.Close()
	<-writeDone
}

func (s *Server) writeSocket(conn *websocket.Conn, sub *realtime.Subscription, initial []domain.RoomEvent, last int64, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	send := func(e domain.RoomEvent) error {
		if e.RoomSeq <= last {
			return nil
		}
		if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		if err := conn.WriteJSON(e); err != nil {
			return err
		}
		last = e.RoomSeq
		return nil
	}
	for _, e := range initial {
		if send(e) != nil {
			return
		}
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
func currentUser(r *http.Request) domain.User { return r.Context().Value(userKey).(domain.User) }

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		writeError(w, domain.ErrInvalid, "invalid JSON body")
		return false
	}
	return true
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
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
	}
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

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
func (s *Server) requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), contextKey("request_id"), id)))
	})
}
func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		s.logger.Info("http request", "method", r.Method, "path", r.URL.Path, "duration", time.Since(start))
	})
}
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
