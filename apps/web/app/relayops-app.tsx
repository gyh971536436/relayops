"use client";

/** Incident 房间主界面：API 查询、WebSocket 投影、Agent Run、审批和异步执行时间线。 */

import { FormEvent, useCallback, useEffect, useMemo, useRef, useState } from "react";

const API_BASE = process.env.NEXT_PUBLIC_API_BASE ?? "http://localhost:8080";
const WS_BASE = process.env.NEXT_PUBLIC_WS_BASE ?? "ws://localhost:8080";

type User = { id: string; email: string; display_name: string };
type Tokens = { access_token: string; refresh_token: string; expires_at: string; user: User };
type Incident = {
  id: string; room_id: string; title: string; severity: string; status: string;
  service_name: string; environment: string; version: number; last_seq: number;
  started_at: string; updated_at: string;
};
type RoomEvent = {
  event_id: string; room_id: string; room_seq: number; event_type: string;
  actor_type: string; actor_name?: string; payload: Record<string, unknown> | string;
  created_at: string;
};
type AgentRun = {
  run_id: string; incident_id: string; status: string; current_step: string;
  model: string; prompt_version: string; deadline_at: string; result?: Record<string, unknown>;
  error_message?: string; started_at: string; finished_at?: string;
};
type AgentStep = {
  id: string; agent_run_id: string; step_key: string; agent_name: string;
  step_type: string; status: string; summary: string; output: Record<string, unknown>;
  occurred_at: string;
};
type TraceEvent = { id: string; event_key: string; event_type: string; stage?: string; agent_name?: string; skill_id?: string; skill_version?: string; status: string; occurred_at: string; attributes: Record<string, unknown> };
type Remediation = {
  tool_call: { tool_call_id: string; tool_name: string; arguments: Record<string, unknown>; risk_level: string; status: string; result?: Record<string, unknown> };
  approval: { approval_id: string; status: string; expires_at: string; version: number; reason?: string };
};
type IncidentCollaboration = {
  assignment: { incident_id: string; tenant_id: string; owner_team_id: string; team_slug: string; team_name: string; routing_reason: Record<string, unknown> };
  participants: Array<{ user_id: string; email: string; display_name: string; role: "COMMANDER" | "RESPONDER" | "OBSERVER"; source: string }>;
  agents: Array<{ agent_key: string; display_name: string; role: "INVESTIGATOR" | "VERIFIER" }>;
};
type AlertGroupDetail = {
  group: { id: string; group_key: string; state: string; alert_count: number; service: string; alert_class: string; severity: string };
  members: Array<{ alert_event_id: string }>;
  decisions: Array<{ decision_type: string; reason: string; confidence: number }>;
};

const statusLabel: Record<string, string> = {
  TRIGGERED: "Triggered", INVESTIGATING: "Investigating", MITIGATING: "Mitigating",
  MONITORING: "Monitoring", RESOLVED: "Resolved", CLOSED: "Closed",
};

/** Incident 指挥台：列表、实时时间线、Agent 调查、审批回滚与协作投影。 */
export function RelayOpsApp() {
  const [tokens, setTokens] = useState<Tokens | null>(null);
  const [incidents, setIncidents] = useState<Incident[]>([]);
  const [selectedID, setSelectedID] = useState<string | null>(null);
  const [events, setEvents] = useState<RoomEvent[]>([]);
  const [socketState, setSocketState] = useState<"live" | "connecting" | "offline">("offline");
  const [error, setError] = useState("");
  const [showCreate, setShowCreate] = useState(false);
  const [agentRun, setAgentRun] = useState<AgentRun | null>(null);
  const [agentSteps, setAgentSteps] = useState<AgentStep[]>([]);
  const [traceEvents, setTraceEvents] = useState<TraceEvent[]>([]);
  const [agentBusy, setAgentBusy] = useState(false);
  const [remediation, setRemediation] = useState<Remediation | null>(null);
  const [collaboration, setCollaboration] = useState<IncidentCollaboration | null>(null);
  const [alertGroups, setAlertGroups] = useState<AlertGroupDetail[]>([]);
  const [approvalBusy, setApprovalBusy] = useState(false);
  const socketRef = useRef<WebSocket | null>(null);
  const reconnectRef = useRef<number | null>(null);
  const refreshRef = useRef<Promise<Tokens> | null>(null);
  const cursorRef = useRef<Record<string, number>>({});
  const collaborationGenerationRef = useRef(0);
  const agentGenerationRef = useRef(0);
  const [remediationIncidentID, setRemediationIncidentID] = useState<string | null>(null);

  useEffect(() => {
    const raw = localStorage.getItem("relayops.tokens");
    // 浏览器存储是这个一次性 Effect 需要同步的外部来源。
    if (raw) {
      try {
        const value: unknown = JSON.parse(raw);
        // eslint-disable-next-line react-hooks/set-state-in-effect
        if (isTokens(value)) setTokens(value);
        else localStorage.removeItem("relayops.tokens");
      } catch { localStorage.removeItem("relayops.tokens"); }
    }
  }, []);

  /** 用 refresh_token 轮换会话，避免 WebSocket 与 API 因过期中断。 */
  const refreshSession = useCallback(async (): Promise<Tokens> => {
    if (!tokens) throw new Error("登录已失效");
    if (!refreshRef.current) {
      refreshRef.current = fetch(`${API_BASE}/api/v1/auth/refresh`, {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ refresh_token: tokens.refresh_token }),
      }).then(async (response) => {
        const body = await response.json().catch(() => ({}));
        if (!response.ok) throw new Error("登录已过期，请重新登录");
        localStorage.setItem("relayops.tokens", JSON.stringify(body.data));
        setTokens(body.data);
        return body.data as Tokens;
      }).finally(() => { refreshRef.current = null; });
    }
    return refreshRef.current;
  }, [tokens]);

  /** 调用 Core REST API；401 时自动刷新 Token 后重试。 */
  const api = useCallback(async <T,>(path: string, init?: RequestInit): Promise<T> => {
    if (!tokens) throw new Error("请先登录");
    /** 带当前 access_token 发起一次授权请求。 */
    const request = (accessToken: string) => fetch(`${API_BASE}${path}`, {
      ...init,
      headers: { "Content-Type": "application/json", Authorization: `Bearer ${accessToken}`, ...(init?.headers ?? {}) },
    });
    let response = await request(tokens.access_token);
    if (response.status === 401) {
      const renewed = await refreshSession();
      response = await request(renewed.access_token);
    }
    const body = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(body?.error?.message ?? `请求失败 (${response.status})`);
    return body.data as T;
  }, [refreshSession, tokens]);

  /** 拉取租户 Incident 列表并默认选中第一条，驱动左侧房间栏。 */
  const loadIncidents = useCallback(async () => {
    if (!tokens) return;
    try {
      const list = await api<Incident[]>("/api/v1/incidents");
      setIncidents(list);
      setSelectedID((current) => current ?? list[0]?.id ?? null);
      setError("");
    } catch (e) { setError(messageOf(e)); }
  }, [api, tokens]);

  useEffect(() => {
    // 异步请求在 I/O 完成后更新状态，不在本次 Effect 执行过程中更新。
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void loadIncidents();
  }, [loadIncidents]);

  const selected = useMemo(() => incidents.find((item) => item.id === selectedID) ?? null, [incidents, selectedID]);
  const visibleEvents = useMemo(() => selected ? events.filter((event) => event.room_id === selected.room_id) : [], [events, selected]);
  const visibleAgentRun = agentRun?.incident_id === selected?.id ? agentRun : null;
  const agentActive = visibleAgentRun !== null && ["PENDING", "RUNNING", "EXECUTING", "VERIFYING"].includes(visibleAgentRun.status);

  /** 按 event_id 合并房间事件，并推进连续 Cursor 供断线补拉。 */
  const mergeEvents = useCallback((incoming: RoomEvent[]) => {
    setEvents((current) => {
      const byID = new Map(current.map((event) => [event.event_id, event]));
      for (const event of incoming) byID.set(event.event_id, event);
      const merged = [...byID.values()].sort((a, b) => a.room_seq - b.room_seq);
      // Cursor 表示“从 1 开始连续收到的最高序号”，不是见过的最大序号。
      // Pub/Sub 可能先到 12 后到 11；若直接记 12，重连 after_seq=12 会永久跳过 11。
      const sequences = new Map<string, Set<number>>();
      for (const event of merged) {
        if (!sequences.has(event.room_id)) sequences.set(event.room_id, new Set());
        sequences.get(event.room_id)?.add(event.room_seq);
      }
      for (const [roomID, seen] of sequences) {
        let contiguous = cursorRef.current[roomID] ?? 0;
        while (seen.has(contiguous + 1)) contiguous += 1;
        cursorRef.current[roomID] = contiguous;
      }
      return merged;
    });
  }, []);

  /** 加载当前 Incident 的值班成员、路由归属和告警分组压缩结果。 */
  const loadCollaboration = useCallback(async () => {
    if (!tokens || !selected) return;
    const generation = ++collaborationGenerationRef.current;
    const incidentID = selected.id;
    try {
      const [room, groups] = await Promise.all([
        api<IncidentCollaboration>(`/api/v1/incidents/${incidentID}/collaboration`),
        api<AlertGroupDetail[]>(`/api/v1/incidents/${incidentID}/alert-groups`),
      ]);
      if (generation !== collaborationGenerationRef.current) return;
      setCollaboration(room);
      setAlertGroups(groups);
    } catch (e) { if (generation === collaborationGenerationRef.current) setError(messageOf(e)); }
  }, [api, selected, tokens]);

  useEffect(() => {
    // 异步完成后才更新远端协作投影；规则无法跨函数识别这个边界。
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void loadCollaboration();
  }, [loadCollaboration]);

  /** 加载最新 Agent Run、步骤、Trace 与待审批修复提案。 */
  const loadAgent = useCallback(async () => {
    if (!tokens || !selected) return;
    const generation = ++agentGenerationRef.current;
    const incidentID = selected.id;
    try {
      const run = await api<AgentRun>(`/api/v1/incidents/${incidentID}/agent-runs/latest`);
      if (generation !== agentGenerationRef.current) return;
      setAgentRun(run);
      const steps = await api<AgentStep[]>(`/api/v1/agent-runs/${run.run_id}/steps`);
      if (generation !== agentGenerationRef.current) return;
      setAgentSteps(steps);
      const trace = await api<TraceEvent[]>(`/api/v1/agent-runs/${run.run_id}/trace`);
      if (generation !== agentGenerationRef.current) return;
      setTraceEvents(trace);
      try {
        const value = await api<Remediation>(`/api/v1/incidents/${incidentID}/remediation`);
        if (generation === agentGenerationRef.current) { setRemediation(value); setRemediationIncidentID(incidentID); }
      } catch { if (generation === agentGenerationRef.current) { setRemediation(null); setRemediationIncidentID(null); } }
    } catch {
      if (generation !== agentGenerationRef.current) return;
      setAgentRun(null);
      setAgentSteps([]);
      setTraceEvents([]);
      setRemediation(null);
      setRemediationIncidentID(null);
    }
  }, [api, selected, tokens]);

  useEffect(() => {
    // 轮询只针对活跃 Run；时间线事件仍以 WebSocket 推送为主要来源。
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void loadAgent();
    if (!agentActive) return;
    const timer = window.setInterval(() => void loadAgent(), 1000);
    return () => window.clearInterval(timer);
  }, [agentActive, loadAgent]);

  useEffect(() => {
    if (!tokens || !selected) return;
    let cancelled = false;
    let attempt = 0;
    /** 订阅房间 WebSocket，并用 HTTP 分页补齐断线期间的事件缺口。 */
    const connect = async () => {
      setSocketState("connecting");
      try {
        const lastSeq = cursorRef.current[selected.room_id] ?? 0;
        let accessToken = tokens.access_token;
        if (Date.parse(tokens.expires_at) <= Date.now() + 30_000) accessToken = (await refreshSession()).access_token;
        if (cancelled) return;
        const url = `${WS_BASE}/ws?token=${encodeURIComponent(accessToken)}&room_id=${selected.room_id}&after_seq=${lastSeq}`;
        const socket = new WebSocket(url);
        socketRef.current = socket;
        socket.onopen = () => {
          attempt = 0;
          setSocketState("live");
          // 先建立实时订阅，再从连接前 Cursor 走 HTTP 分页补拉；两路按 event_id 去重，因此没有竞态缺口。
          void (async () => {
            let cursor = lastSeq;
            for (;;) {
              const batch = await api<RoomEvent[]>(`/api/v1/incidents/${selected.id}/events?after_seq=${cursor}&limit=100`);
              if (cancelled) return;
              mergeEvents(batch);
              if (batch.length < 100) break;
              cursor = batch[batch.length - 1].room_seq;
            }
          })().catch((e) => setError(messageOf(e)));
        };
        socket.onmessage = (message) => {
          try {
            const event = JSON.parse(message.data) as RoomEvent;
            mergeEvents([event]);
            if (event.event_type.startsWith("incident.participant_") || event.event_type === "incident.escalated") void loadCollaboration();
            if (event.event_type === "incident.status_changed") void loadIncidents();
            if (event.event_type.startsWith("agent.") || event.event_type.startsWith("approval.") || event.event_type.startsWith("execution.") || event.event_type.startsWith("tool.call.")) void loadAgent();
          } catch { /* 忽略格式错误的服务端事件 */ }
        };
        socket.onclose = async () => {
          if (cancelled) return;
          setSocketState("offline");
          if (attempt === 0) {
            try {
              const renewed = await refreshSession();
              if (cancelled || renewed.access_token !== tokens.access_token) return;
            } catch { /* API 不可达时继续使用有界退避，避免紧密重连。 */ }
          }
          const delay = Math.min(1000 * 2 ** attempt++, 10000);
          reconnectRef.current = window.setTimeout(connect, delay);
        };
      } catch (e) { setError(messageOf(e)); setSocketState("offline"); }
    };
    void connect();
    return () => {
      cancelled = true;
      socketRef.current?.close();
      if (reconnectRef.current) window.clearTimeout(reconnectRef.current);
    };
  }, [api, loadAgent, loadCollaboration, loadIncidents, mergeEvents, refreshSession, selected, tokens]);

  /** 用演示账号登录 Core，并把会话写入本地存储。 */
  const login = async (email: string, password: string) => {
    const response = await fetch(`${API_BASE}/api/v1/auth/login`, {
      method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ email, password }),
    });
    const body = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(body?.error?.message ?? "登录失败");
    localStorage.setItem("relayops.tokens", JSON.stringify(body.data));
    setTokens(body.data);
  };

  /** 关闭实时连接并清除本地会话，退出指挥台。 */
  const logout = () => { socketRef.current?.close(); localStorage.removeItem("relayops.tokens"); setTokens(null); setIncidents([]); setEvents([]); };

  /** 向当前房间发送协作消息，并立即合并进时间线。 */
  const sendMessage = async (content: string) => {
    if (!selected) return;
    const event = await api<RoomEvent>(`/api/v1/incidents/${selected.id}/messages`, {
      method: "POST", body: JSON.stringify({ client_message_id: crypto.randomUUID(), content }),
    });
    mergeEvents([event]);
  };

  /** 手动创建 Incident 房间并切换到新房间。 */
  const createIncident = async (input: Record<string, string>) => {
    const incident = await api<Incident>("/api/v1/incidents", { method: "POST", body: JSON.stringify(input) });
    setIncidents((current) => [incident, ...current]); setSelectedID(incident.id); setShowCreate(false);
  };

  /** 将 Incident 转入调查态并启动层级式 AI 调查 Run。 */
  const startInvestigation = async () => {
    if (!selected || agentBusy) return;
    setAgentBusy(true);
    try {
      let incident = selected;
      if (selected.status === "TRIGGERED") {
        incident = await api<Incident>(`/api/v1/incidents/${selected.id}/status`, {
          method: "PATCH", body: JSON.stringify({ target_status: "INVESTIGATING", expected_version: selected.version }),
        });
        setIncidents((items) => items.map((item) => item.id === incident.id ? incident : item));
      }
      const run = await api<AgentRun>(`/api/v1/incidents/${incident.id}/agent-runs`, { method: "POST", body: "{}" });
      setAgentRun(run); setAgentSteps([]); setRemediationIncidentID(incident.id);
    } catch (e) { setError(messageOf(e)); }
    finally { setAgentBusy(false); }
  };

  /** 对修复提案做人工批准或拒绝，批准后由 Executor 异步执行副作用。 */
  const decideApproval = async (decision: "APPROVED" | "REJECTED") => {
    if (!remediation || approvalBusy) return;
    setApprovalBusy(true);
    try {
      const updated = await api<Remediation>(`/api/v1/approvals/${remediation.approval.approval_id}/decision`, {
        method: "POST", body: JSON.stringify({ decision, expected_version: remediation.approval.version, reason: decision === "APPROVED" ? "Operator reviewed evidence and approved staging rollback." : "Operator rejected the proposed action." }),
      });
      setRemediation(updated); await loadAgent();
    } catch (e) { setError(messageOf(e)); }
    finally { setApprovalBusy(false); }
  };

  if (!tokens) return <LoginScreen onLogin={login} />;

  return (
    <main className="app-shell">
      <aside className="rail">
        <div className="brand-mark">R</div>
        <nav aria-label="Primary"><button className="rail-button active" aria-label="Incidents">⌁</button><button className="rail-button" aria-label="Knowledge">⌘</button><button className="rail-button" aria-label="Analytics">⌗</button></nav>
        <div className="avatar" title={tokens.user.display_name}>{initials(tokens.user.display_name)}</div>
      </aside>

      <section className="incident-sidebar">
        <header className="sidebar-header"><div><p className="eyebrow">RELAYOPS</p><h1>Incident command</h1></div><button className="icon-button" onClick={() => setShowCreate(true)} aria-label="Create incident">＋</button></header>
        <div className="sidebar-filter"><span>Open incidents</span><span className="count-badge">{incidents.filter(i => !["RESOLVED", "CLOSED"].includes(i.status)).length}</span></div>
        <div className="incident-list">
          {incidents.map((incident) => <IncidentCard key={incident.id} incident={incident} active={incident.id === selectedID} onClick={() => setSelectedID(incident.id)} />)}
          {!incidents.length && <div className="empty-card">还没有 Incident。创建一个开始协作。</div>}
        </div>
        <footer className="sidebar-footer"><button onClick={logout}>退出演示账号</button><span>{tokens.user.email}</span></footer>
      </section>

      <section className="workspace">
        {error && <div className="error-banner">{error}<button onClick={() => setError("")}>×</button></div>}
        {selected ? <>
          <header className="workspace-header">
            <div><div className="title-line"><span className={`severity-dot ${selected.severity.toLowerCase()}`} /> <h2>{selected.title}</h2><span className={`status-pill ${selected.status.toLowerCase()}`}>{statusLabel[selected.status]}</span></div><p>{selected.service_name} <span>·</span> {selected.environment} <span>·</span> started {relativeTime(selected.started_at)}</p></div>
            <div className="header-actions"><span className={`live-state ${socketState}`}>{socketState === "live" ? "Live" : socketState}</span>{!["RESOLVED", "CLOSED"].includes(selected.status) && !agentActive && <button className="primary-button" disabled={agentBusy} onClick={startInvestigation}>{agentBusy ? "Starting…" : visibleAgentRun ? "Run again" : "Start AI investigation"}</button>}</div>
          </header>

          <div className="workspace-grid">
            <section className="timeline-panel">
              <div className="section-label"><span>Incident timeline</span><span>#{selected.id.slice(0, 8)}</span></div>
              <div className="timeline-feed">{visibleEvents.map((event) => <EventItem key={event.event_id} event={event} />)}{!visibleEvents.length && <div className="timeline-empty">正在同步事件历史…</div>}</div>
              <MessageComposer onSend={sendMessage} disabled={socketState === "connecting"} />
            </section>

            <aside className="context-panel">
              <section className="context-card summary-card"><p className="eyebrow">CURRENT STATE</p><div className="state-row"><strong>{statusLabel[selected.status]}</strong><span>v{selected.version}</span></div><p>Room sequence <b>{Math.max(selected.last_seq, visibleEvents.at(-1)?.room_seq ?? 0)}</b></p></section>
              <CollaborationPanel collaboration={collaboration?.assignment.incident_id === selected.id ? collaboration : null} />
              <AlertGroupsPanel groups={collaboration?.assignment.incident_id === selected.id ? alertGroups : []} />
              <AgentPanel run={visibleAgentRun} steps={visibleAgentRun ? agentSteps : []} />
              <TracePanel events={visibleAgentRun ? traceEvents : []} />
              <RemediationPanel remediation={remediationIncidentID === selected.id ? remediation : null} busy={approvalBusy} onDecision={decideApproval} />
              <section className="context-card"><h3>Response checklist</h3><ul className="checklist"><li className="done">Incident room created</li><li className={selected.status !== "TRIGGERED" ? "done" : ""}>Investigation acknowledged</li><li className={visibleAgentRun && agentSteps.length > 0 ? "done" : ""}>Evidence collected</li><li className={remediationIncidentID === selected.id && remediation?.approval.status === "APPROVED" ? "done" : ""}>Mitigation approved</li><li className={visibleAgentRun && agentSteps.some(step => step.step_type === "VERIFICATION" && step.status === "SUCCEEDED") ? "done" : ""}>Recovery verified</li></ul></section>
              <section className="context-card architecture-note"><p className="eyebrow">DELIVERY MODEL</p><strong>PostgreSQL is the source of truth.</strong><p>WebSocket gives low latency; cursor sync repairs disconnects and slow consumers.</p></section>
            </aside>
          </div>
        </> : <div className="select-empty"><div className="brand-mark large">R</div><h2>Select an incident</h2><p>Choose a room from the left or create a new incident.</p></div>}
      </section>
      {showCreate && <CreateIncidentModal onClose={() => setShowCreate(false)} onCreate={createIncident} />}
    </main>
  );
}

/** 演示登录页：用种子账号进入 Incident 指挥台。 */
function LoginScreen({ onLogin }: { onLogin: (email: string, password: string) => Promise<void> }) {
  const [email, setEmail] = useState("demo@relayops.local"); const [password, setPassword] = useState("relayops-demo"); const [error, setError] = useState(""); const [busy, setBusy] = useState(false);
  /** 提交演示账号凭证并进入指挥台。 */
  const submit = async (event: FormEvent) => { event.preventDefault(); setBusy(true); setError(""); try { await onLogin(email, password); } catch (e) { setError(messageOf(e)); } finally { setBusy(false); } };
  return <main className="login-shell"><section className="login-story"><div className="wordmark"><span className="brand-mark">R</span> RelayOps</div><div className="story-copy"><p className="eyebrow">INCIDENT RESPONSE, EXPLAINED</p><h1>Turn noisy alerts into a shared line of evidence.</h1><p>Realtime collaboration today. Safe, reviewable AI operations next.</p></div><div className="signal-card"><div className="signal-bars"><span/><span/><span/><span/><span/></div><div><strong>order-service recovered</strong><p>Error rate 31.2% → 0.8%</p></div></div></section><section className="login-panel"><form onSubmit={submit}><p className="eyebrow">LOCAL DEMO</p><h2>Enter incident command</h2><p className="muted">Use the seeded account to inspect the Phase 1 collaboration flow.</p><label>Email<input value={email} onChange={(e) => setEmail(e.target.value)} type="email" autoComplete="email" /></label><label>Password<input value={password} onChange={(e) => setPassword(e.target.value)} type="password" autoComplete="current-password" /></label>{error && <p className="form-error">{error}</p>}<button className="primary-button login-button" disabled={busy}>{busy ? "Connecting…" : "Continue to RelayOps"}</button><small>Credentials are local fixtures. Change them before any shared deployment.</small></form></section></main>;
}

/** 侧栏卡片：展示单条 Incident 的严重级别、标题和状态，供值班员切换房间。 */
function IncidentCard({ incident, active, onClick }: { incident: Incident; active: boolean; onClick: () => void }) { return <button className={`incident-card ${active ? "active" : ""}`} onClick={onClick}><div className="incident-card-top"><span className={`severity-tag ${incident.severity.toLowerCase()}`}>{incident.severity}</span><time>{relativeTime(incident.updated_at)}</time></div><strong>{incident.title}</strong><p>{incident.service_name} · {incident.environment}</p><div className="incident-card-bottom"><span className={`mini-status ${incident.status.toLowerCase()}`}>{statusLabel[incident.status]}</span><span>seq {incident.last_seq}</span></div></button>; }

/** 时间线条目：把协作消息与系统事件渲染成房间时间线。 */
function EventItem({ event }: { event: RoomEvent }) {
  const payload = typeof event.payload === "string" ? safeJSON(event.payload) : event.payload;
  const isMessage = event.event_type === "message.created";
  const content = typeof payload?.content === "string" ? payload.content : null;
  return <article className={`event-item ${isMessage ? "message" : "system"}`}><div className="event-marker">{isMessage ? initials(event.actor_name ?? "U") : event.event_type.includes("status") ? "↗" : "◆"}</div><div className="event-body"><div className="event-meta"><strong>{isMessage ? event.actor_name ?? "Operator" : eventTitle(event)}</strong><span>#{event.room_seq}</span><time>{formatTime(event.created_at)}</time></div>{content ? <p>{content}</p> : <EventPayload event={event} payload={payload} />}</div></article>;
}
/** 把房间事件载荷翻译成可读摘要，覆盖调查、审批与执行生命周期。 */
function EventPayload({ event, payload }: { event: RoomEvent; payload: Record<string, unknown> }) { if (event.event_type === "incident.created") return <p>Incident opened for <b>{String(payload.service_name)}</b> in <b>{String(payload.environment)}</b>.</p>; if (event.event_type === "incident.routed") return <p>Ownership routed to <b>{String(payload.team_name)}</b> using the most specific matching rule.</p>; if (event.event_type.startsWith("incident.participant_")) return <p>Incident participant updated: <b>{String(payload.user_id)}</b> {payload.role ? `as ${String(payload.role)}` : "removed"}.</p>; if (event.event_type === "incident.escalated") return <p>Escalation policy applied: <b>{String(payload.action)}</b>.</p>; if (event.event_type === "incident.status_changed") return <p>Status moved from <b>{String(payload.from)}</b> to <b>{String(payload.to)}</b>.</p>; if (event.event_type === "agent.run.started") return <p>Coordinator started parallel investigation with Metrics, Logs, Deploy and Runbook agents.</p>; if (["agent.step.completed", "agent.run.completed", "agent.verification.completed"].includes(event.event_type)) return <p><b>{String(payload.agent_name)}</b>: {String(payload.summary)}</p>; if (event.event_type === "tool.call.proposed") return <p>Remediation Agent proposed <b>{String(payload.tool_name)}</b> ({String(payload.risk_level)}). Execution is blocked pending approval.</p>; if (event.event_type === "approval.requested") return <p>Human approval requested before the proposed side effect.</p>; if (event.event_type === "approval.decided") return <p>Operator decision: <b>{String(payload.decision)}</b>.</p>; if (event.event_type === "execution.requested") return <p>Execution task was durably queued; the approval request no longer waits for the rollback.</p>; if (event.event_type === "execution.retry_scheduled") return <p>Execution could not be confirmed. A safe idempotent retry was scheduled.</p>; if (event.event_type === "execution.unknown") return <p>Execution outcome is unknown. Reconciliation is checking the target service before retrying.</p>; if (["execution.completed", "tool.call.completed"].includes(event.event_type)) return <p>Executor completed the registered tool with status <b>{String(payload.status)}</b>.</p>; if (["execution.failed", "execution.dead"].includes(event.event_type)) return <p>Execution stopped with status <b>{String(payload.status)}</b>: {String(payload.reason ?? "retry budget exhausted")}</p>; if (event.event_type === "agent.run.failed") return <p>Agent run failed: {String(payload.error)}</p>; return <pre>{JSON.stringify(payload, null, 2)}</pre>; }

/** 右侧调查面板：展示 Agent Run 状态、步骤证据和诊断结论。 */
function AgentPanel({ run, steps }: { run: AgentRun | null; steps: AgentStep[] }) {
  const diagnosis = run?.result ?? null;
  const evidenceIDs = Array.isArray(diagnosis?.evidence_ids) ? diagnosis.evidence_ids.map(String) : [];
  return <section className="context-card agent-card"><div className="card-heading"><h3>AI investigator</h3><span className={`agent-status ${(run?.status ?? "idle").toLowerCase()}`}>{run?.status ?? "IDLE"}</span></div>{!run ? <div className="agent-placeholder"><span className="pulse-ring" /><div><strong>Ready for investigation</strong><small>Coordinator + 4 specialist agents</small></div></div> : <><p className="agent-run-meta">{run.model} · {run.current_step}</p><div className="agent-steps">{steps.map((step) => <div className="agent-step" key={step.id}><span className={`step-dot ${step.status.toLowerCase()}`} /><div><strong>{agentLabel(step.agent_name)}</strong><p>{step.summary}</p></div></div>)}{["PENDING", "RUNNING"].includes(run.status) && <div className="agent-step"><span className="step-dot running"/><div><strong>Working</strong><p>Waiting for specialist evidence…</p></div></div>}</div>{diagnosis && <div className="diagnosis-box"><p className="eyebrow">DIAGNOSIS</p><strong>{String(diagnosis.root_cause_hypothesis ?? diagnosis.summary ?? "Investigation completed")}</strong><p>{String(diagnosis.recommended_action ?? "")}</p><div className="confidence-row"><span>Confidence</span><b>{Math.round(Number(diagnosis.confidence ?? 0) * 100)}%</b></div>{evidenceIDs.length > 0 && <div className="evidence-tags">{evidenceIDs.slice(0, 5).map((id) => <span key={id}>{id}</span>)}</div>}</div>}{run.error_message && <p className="form-error">{run.error_message}</p>}</>}</section>;
}

/** 展示最近的 Agent Trace 事件，便于核对 Skill 与阶段执行。 */
function TracePanel({ events }: { events: TraceEvent[] }) {
  if (!events.length) return null;
  return <section className="context-card"><div className="card-heading"><h3>Agent trace</h3><span>{events.length} events</span></div><div className="agent-steps">{events.slice(-8).map((event) => <div className="agent-step" key={event.id}><span className={`step-dot ${event.status.toLowerCase()}`} /><div><strong>{event.stage ?? event.event_type}</strong><p>{event.skill_id ? `${event.skill_id}@${event.skill_version}` : event.agent_name ?? event.event_key}</p></div></div>)}</div></section>;
}

/** 展示值班团队、路由归属和系统 Agent 参与者。 */
function CollaborationPanel({ collaboration }: { collaboration: IncidentCollaboration | null }) {
  if (!collaboration) return <section className="context-card"><h3>Response team</h3><p>正在解析服务归属与值班成员…</p></section>;
  return <section className="context-card"><div className="card-heading"><h3>Response team</h3><span className="owner-badge">{collaboration.assignment.team_slug}</span></div><p className="routing-copy">由 {collaboration.assignment.team_name} 负责 · {collaboration.assignment.tenant_id}</p><div className="participant-list">{collaboration.participants.map((participant) => <div className="participant" key={participant.user_id}><span className="participant-avatar">{initials(participant.display_name)}</span><div><strong>{participant.display_name}</strong><small>{participant.email}</small></div><b className={`participant-role ${participant.role.toLowerCase()}`}>{participant.role}</b></div>)}{collaboration.agents.map((agent) => <div className="participant" key={agent.agent_key}><span className="participant-avatar agent">AI</span><div><strong>{agent.display_name}</strong><small>System agent · durable run state</small></div><b className="participant-role responder">{agent.role}</b></div>)}</div></section>;
}

/** 展示告警分组压缩结果，说明多条告警如何收敛到当前 Incident。 */
function AlertGroupsPanel({ groups }: { groups: AlertGroupDetail[] }) {
  if (!groups.length) return null;
  const alertCount = groups.reduce((sum, item) => sum + item.group.alert_count, 0);
  return <section className="context-card"><div className="card-heading"><h3>Alert correlation</h3><span className="compression-badge">{alertCount} → {groups.length}</span></div><div className="alert-group-list">{groups.map((item) => { const decision = item.decisions.at(-1); return <div className="alert-group" key={item.group.id}><div><strong>{item.group.alert_class}</strong><span>{item.group.state} · {item.group.alert_count} alerts</span></div><p>{decision?.reason ?? "Grouped by stable alert dimensions"}</p></div>; })}</div></section>;
}

/** 修复审批卡：展示拟执行工具参数，并允许值班员批准或拒绝回滚。 */
function RemediationPanel({ remediation, busy, onDecision }: { remediation: Remediation | null; busy: boolean; onDecision: (decision: "APPROVED" | "REJECTED") => Promise<void> }) {
  if (!remediation) return null;
  const args = remediation.tool_call.arguments;
  return <section className="context-card remediation-card"><div className="card-heading"><h3>Remediation approval</h3><span className="risk-badge">{remediation.tool_call.risk_level}</span></div><p className="tool-name">{remediation.tool_call.tool_name}</p><div className="argument-grid"><span>Service</span><b>{String(args.service)}</b><span>Version</span><b>{String(args.expected_current_version)} → {String(args.target_version)}</b><span>Tool status</span><b>{remediation.tool_call.status}</b></div>{remediation.approval.status === "PENDING" ? <><p className="approval-warning">This action changes deployment state. Review the evidence before execution.</p><div className="approval-actions"><button disabled={busy} onClick={() => void onDecision("REJECTED")}>Reject</button><button className="primary-button" disabled={busy} onClick={() => void onDecision("APPROVED")}>{busy ? "Queuing…" : "Approve rollback"}</button></div></> : <p className={`decision-result ${remediation.approval.status.toLowerCase()}`}>Decision: {remediation.approval.status}</p>}</section>;
}

/** 房间底部输入框：向当前 Incident 时间线发送协作消息。 */
function MessageComposer({ onSend, disabled }: { onSend: (content: string) => Promise<void>; disabled: boolean }) { const [content, setContent] = useState(""); const [busy, setBusy] = useState(false); const [error, setError] = useState("");
  /** 提交一条房间消息并清空输入框。 */
  const submit = async (event: FormEvent) => { event.preventDefault(); const value = content.trim(); if (!value) return; setBusy(true); setError(""); try { await onSend(value); setContent(""); } catch (e) { setError(messageOf(e)); } finally { setBusy(false); } }; return <form className="composer" onSubmit={submit}><div className="composer-avatar">LC</div><div className="composer-input"><input value={content} onChange={(e) => setContent(e.target.value)} placeholder="Share evidence or coordinate the response…" maxLength={4000} />{error && <small className="form-error">{error}</small>}</div><button disabled={disabled || busy || !content.trim()} aria-label="Send message">↑</button></form>; }

/** 创建 Incident 弹窗：填写标题、服务和指纹后打开新协作房间。 */
function CreateIncidentModal({ onClose, onCreate }: { onClose: () => void; onCreate: (input: Record<string, string>) => Promise<void> }) { const [busy, setBusy] = useState(false); const [error, setError] = useState(""); const [fingerprint] = useState(() => `manual:${crypto.randomUUID()}`);
  /** 把表单字段提交给 Core 以创建新 Incident。 */
  const submit = async (event: FormEvent<HTMLFormElement>) => { event.preventDefault(); setBusy(true); setError(""); const data = new FormData(event.currentTarget); try { await onCreate(Object.fromEntries(data.entries()) as Record<string, string>); } catch (e) { setError(messageOf(e)); setBusy(false); } }; return <div className="modal-backdrop" onMouseDown={(e) => e.target === e.currentTarget && onClose()}><form className="modal" onSubmit={submit}><div className="modal-heading"><div><p className="eyebrow">NEW RESPONSE</p><h2>Create incident</h2></div><button type="button" onClick={onClose}>×</button></div><label>Title<input name="title" defaultValue="order-service v42 error regression" required minLength={3} maxLength={200}/></label><div className="form-grid"><label>Severity<select name="severity" defaultValue="SEV2"><option>SEV1</option><option>SEV2</option><option>SEV3</option><option>SEV4</option></select></label><label>Environment<select name="environment" defaultValue="staging"><option>staging</option><option>production</option><option>development</option></select></label></div><label>Service<input name="service_name" defaultValue="order-service" required /></label><label>Alert fingerprint<input name="alert_fingerprint" defaultValue={fingerprint} required /></label>{error && <p className="form-error">{error}</p>}<div className="modal-actions"><button type="button" onClick={onClose}>Cancel</button><button className="primary-button" disabled={busy}>{busy ? "Creating…" : "Open incident"}</button></div></form></div>; }

/** 把房间事件类型映射为时间线标题。 */
function eventTitle(event: RoomEvent) { return event.event_type === "incident.created" ? "Incident created" : event.event_type === "incident.routed" ? "Ownership assigned" : event.event_type.startsWith("incident.participant_") ? "Response team updated" : event.event_type === "incident.escalated" ? "Escalation applied" : event.event_type === "incident.status_changed" ? "Status updated" : event.event_type === "agent.run.started" ? "AI investigation started" : event.event_type === "agent.run.completed" ? "AI diagnosis completed" : event.event_type === "agent.step.completed" ? "Agent evidence received" : event.event_type; }
/** 把 Agent 内部名称转成指挥台可读标签。 */
function agentLabel(name: string) { return name === "coordinator" ? "Coordinator" : name === "evidence_aggregator" ? "Evidence aggregator" : `${name[0]?.toUpperCase()}${name.slice(1)} agent`; }
/** 解析事件载荷 JSON；失败时保留原始字符串以免时间线空白。 */
function safeJSON(raw: string): Record<string, unknown> { try { return JSON.parse(raw); } catch { return { value: raw }; } }
/** 把未知错误转成界面可展示的中文/英文消息。 */
function messageOf(error: unknown) { return error instanceof Error ? error.message : "Unexpected error"; }
/** 校验本地存储的会话对象，避免损坏 Token 进入指挥台。 */
function isTokens(value: unknown): value is Tokens { if (!value || typeof value !== "object") return false; const item = value as Partial<Tokens>; return typeof item.access_token === "string" && typeof item.refresh_token === "string" && typeof item.expires_at === "string" && !!item.user && typeof item.user.display_name === "string" && typeof item.user.email === "string"; }
/** 从显示名生成头像缩写。 */
function initials(name: string) { return name.split(/\s+/).map((part) => part[0]).join("").slice(0, 2).toUpperCase(); }
/** 把事件时间格式化为时间线时钟。 */
function formatTime(value: string) { return new Intl.DateTimeFormat("en", { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false }).format(new Date(value)); }
/** 把更新时间显示为相对时间，供侧栏卡片排序感知。 */
function relativeTime(value: string) { const seconds = Math.max(0, Math.floor((Date.now() - new Date(value).getTime()) / 1000)); if (seconds < 60) return `${seconds}s ago`; if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`; if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`; return `${Math.floor(seconds / 86400)}d ago`; }
