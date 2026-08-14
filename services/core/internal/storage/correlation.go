// correlation.go 在 PostgreSQL 事务中实现确定性分组、拓扑抑制和延迟建 Incident。
package storage

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/correlation"
	"github.com/relayops/relayops/services/core/internal/domain"
)

const alertGroupColumns = `id,tenant_id,group_key,group_key_version,generation,state,service_name,environment,region,
	alert_class,severity,title,alert_count,incident_id,inhibited_by_group_id,window_start,last_event_at,state_changed_at,
	ready_at,next_update_at,next_repeat_at,version,created_at,updated_at`

// scanAlertGroup 将查询行映射为 AlertGroup。关联、刷新就绪组和 Incident 详情查询共用它。
func scanAlertGroup(row pgx.Row) (domain.AlertGroup, error) {
	var group domain.AlertGroup
	err := row.Scan(&group.ID, &group.TenantID, &group.GroupKey, &group.GroupKeyVersion, &group.Generation,
		&group.State, &group.Service, &group.Environment, &group.Region, &group.AlertClass, &group.Severity,
		&group.Title, &group.AlertCount, &group.IncidentID, &group.InhibitedByGroupID, &group.WindowStart,
		&group.LastEventAt, &group.StateChangedAt, &group.ReadyAt, &group.NextUpdateAt, &group.NextRepeatAt,
		&group.Version, &group.CreatedAt, &group.UpdatedAt)
	return group, err
}

// correlateAlertTx 在租户+group_key 锁下把告警归入确定性分组，并记录关联决策。Projector 用它完成拓扑抑制、状态推进与房间更新事件。
func correlateAlertTx(ctx context.Context, tx pgx.Tx, input domain.AlertEnvelopeV1, rawPolicy domain.CorrelationPolicy) (domain.AlertCorrelationResult, error) {
	policy := correlation.NormalizePolicy(rawPolicy)
	key := correlation.BuildGroupKey(input, policy)
	effectiveAt := correlation.EffectiveAt(input)
	lockKey := input.TenantID + ":" + key.Hash
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, lockKey); err != nil {
		return domain.AlertCorrelationResult{}, err
	}

	group, err := scanAlertGroup(tx.QueryRow(ctx, `SELECT `+alertGroupColumns+` FROM alert_groups
		WHERE tenant_id=$1 AND group_key=$2 ORDER BY generation DESC LIMIT 1 FOR UPDATE`, input.TenantID, key.Hash))
	found := err == nil
	if err != nil && err != pgx.ErrNoRows {
		return domain.AlertCorrelationResult{}, err
	}
	newGeneration := found && group.State == "RESOLVED" && input.Status == "FIRING" && effectiveAt.After(group.StateChangedAt)
	decisionType := "EXACT_GROUP"
	reason := "matched deterministic group key"
	confidence := 1.0
	if !found || newGeneration {
		generation := 1
		if found {
			generation = group.Generation + 1
		}
		decisionType = "NEW_GROUP"
		reason = "no existing generation matched deterministic group key"
		if newGeneration {
			decisionType, reason = "NEW_GENERATION", "firing signal is newer than the resolved generation"
		}
		rootGroupID, rootIncidentID, lookupErr := findTopologyRootTx(ctx, tx, input, effectiveAt, policy.TopologyWindow)
		if lookupErr != nil {
			return domain.AlertCorrelationResult{}, lookupErr
		}
		state := correlation.InitialState(input)
		var inhibitedBy, incidentID *string
		if rootGroupID != "" && input.Status == "FIRING" {
			inhibitedBy = &rootGroupID
			if rootIncidentID != "" {
				incidentID = &rootIncidentID
				state = "FIRING"
			}
			decisionType, reason, confidence = "TOPOLOGY_INHIBITED", "an active upstream dependency group within the correlation window explains this symptom", .8
		}
		title := input.Service + " " + input.AlertClass
		if summary, ok := input.Annotations["summary"].(string); ok && summary != "" {
			title = summary
		}
		now := time.Now().UTC()
		group, err = scanAlertGroup(tx.QueryRow(ctx, `INSERT INTO alert_groups(
			tenant_id,group_key,group_key_version,group_features_json,generation,state,service_name,environment,region,
			alert_class,severity,title,alert_count,incident_id,inhibited_by_group_id,window_start,last_event_at,
			state_changed_at,ready_at,next_update_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,0,$13,$14,$15,$15,$15,$16,$17)
			RETURNING `+alertGroupColumns,
			input.TenantID, key.Hash, policy.StrategyVersion, key.Features, generation, state, input.Service,
			input.Environment, input.Region, input.AlertClass, input.Severity, title, incidentID, inhibitedBy,
			effectiveAt, now.Add(policy.GroupWait), now.Add(policy.GroupInterval)))
		if err != nil {
			return domain.AlertCorrelationResult{}, translate(err)
		}
	} else {
		nextState, stateAt, late := correlation.NextState(group.State, group.StateChangedAt, input)
		if late {
			decisionType, reason, confidence = "LATE_EVENT", "event effective time is older than the current group state", 1
		}
		severity := strongerSeverity(group.Severity, input.Severity)
		group, err = scanAlertGroup(tx.QueryRow(ctx, `UPDATE alert_groups SET state=$2,severity=$3,
			last_event_at=GREATEST(last_event_at,$4),state_changed_at=$5,version=version+1,updated_at=now()
			WHERE id=$1 RETURNING `+alertGroupColumns, group.ID, nextState, severity, effectiveAt, stateAt))
		if err != nil {
			return domain.AlertCorrelationResult{}, err
		}
	}

	command, err := tx.Exec(ctx, `INSERT INTO alert_group_members(alert_group_id,alert_event_id,status,effective_at)
		VALUES($1,$2,$3,$4) ON CONFLICT(alert_event_id) DO NOTHING`, group.ID, input.EventID, input.Status, effectiveAt)
	if err != nil {
		return domain.AlertCorrelationResult{}, err
	}
	if command.RowsAffected() > 0 {
		group, err = scanAlertGroup(tx.QueryRow(ctx, `UPDATE alert_groups SET alert_count=alert_count+1,
			last_event_at=GREATEST(last_event_at,$2),updated_at=now() WHERE id=$1 RETURNING `+alertGroupColumns, group.ID, effectiveAt))
		if err != nil {
			return domain.AlertCorrelationResult{}, err
		}
	}

	features, _ := json.Marshal(map[string]any{"group_key": key.Hash, "group_key_material": json.RawMessage(key.Features),
		"effective_at": effectiveAt, "inhibited_by_group_id": group.InhibitedByGroupID})
	decisionHash := correlation.DecisionHash(input.EventID, group.ID, decisionType, policy.StrategyVersion)
	decision, err := scanCorrelationDecision(tx.QueryRow(ctx, `INSERT INTO correlation_decisions(
		alert_event_id,alert_group_id,incident_id,decision_type,strategy_version,decision_hash,confidence,reason,features_json)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT(alert_event_id,strategy_version) DO UPDATE SET alert_group_id=EXCLUDED.alert_group_id
		RETURNING id,alert_event_id,alert_group_id,incident_id,decision_type,strategy_version,decision_hash,confidence,reason,features_json,created_at`,
		input.EventID, group.ID, group.IncidentID, decisionType, policy.StrategyVersion, decisionHash, confidence, reason, features))
	if err != nil {
		return domain.AlertCorrelationResult{}, translate(err)
	}

	events := make([]domain.RoomEvent, 0, 1)
	if group.IncidentID != nil && (time.Now().After(group.NextUpdateAt) || group.State == "RESOLVED" || decisionType == "TOPOLOGY_INHIBITED") {
		eventType := "alert.group.updated"
		if decisionType == "TOPOLOGY_INHIBITED" {
			eventType = "alert.group.correlated"
		}
		event, appendErr := appendAlertGroupEventTx(ctx, tx, group, eventType, decision)
		if appendErr != nil {
			return domain.AlertCorrelationResult{}, appendErr
		}
		events = append(events, event)
		_, err = tx.Exec(ctx, `UPDATE alert_groups SET next_update_at=now()+make_interval(secs => $2) WHERE id=$1`, group.ID, policy.GroupInterval.Seconds())
		if err != nil {
			return domain.AlertCorrelationResult{}, err
		}
	}
	if group.State == "RESOLVED" {
		_, err = tx.Exec(ctx, `UPDATE alert_groups SET inhibited_by_group_id=NULL,ready_at=now()+make_interval(secs => $2),updated_at=now()
			WHERE inhibited_by_group_id=$1 AND state='OPEN' AND incident_id IS NULL`, group.ID, policy.GroupWait.Seconds())
		if err != nil {
			return domain.AlertCorrelationResult{}, err
		}
	}
	return domain.AlertCorrelationResult{Group: group, Decision: decision, Events: events}, nil
}

// findTopologyRootTx 沿服务依赖向上查找窗口内仍 FIRING 的上游 AlertGroup。新分组用它决定是否被拓扑抑制并挂到已有 Incident。
func findTopologyRootTx(ctx context.Context, tx pgx.Tx, input domain.AlertEnvelopeV1, effectiveAt time.Time, window time.Duration) (string, string, error) {
	var groupID string
	var incidentID *string
	err := tx.QueryRow(ctx, `WITH RECURSIVE dependencies(service_name,depth,path) AS (
		SELECT depends_on_service,1,ARRAY[$3,depends_on_service] FROM service_dependencies
		WHERE tenant_id IN($1,'*') AND environment IN($2,'*') AND service_name=$3
		UNION ALL
		SELECT d.depends_on_service,p.depth+1,p.path||d.depends_on_service
		FROM dependencies p JOIN service_dependencies d ON d.tenant_id IN($1,'*') AND d.environment IN($2,'*') AND d.service_name=p.service_name
		WHERE NOT d.depends_on_service=ANY(p.path) AND p.depth<8
	)
	SELECT g.id,g.incident_id FROM dependencies d JOIN alert_groups g ON g.tenant_id=$1 AND g.environment=$2
		AND g.region=$4 AND g.service_name=d.service_name AND g.state IN('OPEN','FIRING')
		AND g.last_event_at >= $5-make_interval(secs => $6)
	ORDER BY d.depth DESC,g.last_event_at DESC LIMIT 1`, input.TenantID, input.Environment, input.Service,
		input.Region, effectiveAt, window.Seconds()).Scan(&groupID, &incidentID)
	if err == pgx.ErrNoRows {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	if incidentID == nil {
		return groupID, "", nil
	}
	return groupID, *incidentID, nil
}

// appendAlertGroupEventTx 向已挂接 Incident 的房间写入 AlertGroup 事件。关联更新、挂载和 repeat 都通过它进入房间时间线。
func appendAlertGroupEventTx(ctx context.Context, tx pgx.Tx, group domain.AlertGroup, eventType string, decision domain.CorrelationDecision) (domain.RoomEvent, error) {
	if group.IncidentID == nil {
		return domain.RoomEvent{}, domain.ErrConflict
	}
	var roomID string
	if err := tx.QueryRow(ctx, `SELECT id FROM rooms WHERE incident_id=$1`, *group.IncidentID).Scan(&roomID); err != nil {
		return domain.RoomEvent{}, translate(err)
	}
	payload, _ := json.Marshal(map[string]any{"alert_group_id": group.ID, "state": group.State, "service": group.Service,
		"alert_class": group.AlertClass, "alert_count": group.AlertCount, "decision_type": decision.DecisionType,
		"decision_reason": decision.Reason})
	return appendEventTx(ctx, tx, roomID, eventType, "SYSTEM", nil, nil, payload)
}

// scanCorrelationDecision 将查询行映射为 CorrelationDecision。写入决策与 Incident 详情列表共用它。
func scanCorrelationDecision(row pgx.Row) (domain.CorrelationDecision, error) {
	var decision domain.CorrelationDecision
	err := row.Scan(&decision.ID, &decision.AlertEventID, &decision.AlertGroupID, &decision.IncidentID,
		&decision.DecisionType, &decision.StrategyVersion, &decision.DecisionHash, &decision.Confidence,
		&decision.Reason, &decision.Features, &decision.CreatedAt)
	return decision, err
}

// strongerSeverity 取更严重的 SEV 级别。同一 AlertGroup 收到更高优先级告警时用它抬升展示严重度。
func strongerSeverity(first, second string) string {
	rank := map[string]int{"SEV1": 1, "SEV2": 2, "SEV3": 3, "SEV4": 4}
	if rank[second] < rank[first] {
		return second
	}
	return first
}

// FlushReadyAlertGroups 将已度过 group_wait 的根 Group 转成 Incident，并发送 repeat 事件。
func (s *Store) FlushReadyAlertGroups(ctx context.Context, commanderID string, rawPolicy domain.CorrelationPolicy, limit int) ([]domain.RoomEvent, error) {
	policy := correlation.NormalizePolicy(rawPolicy)
	if commanderID == "" {
		return nil, domain.ErrInvalid
	}
	if limit < 1 || limit > 100 {
		limit = 20
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT `+alertGroupColumns+` FROM alert_groups
		WHERE state='OPEN' AND incident_id IS NULL AND inhibited_by_group_id IS NULL AND ready_at<=now()
		ORDER BY severity,ready_at,id FOR UPDATE SKIP LOCKED LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	groups := make([]domain.AlertGroup, 0)
	for rows.Next() {
		group, scanErr := scanAlertGroup(rows)
		if scanErr != nil {
			rows.Close()
			return nil, scanErr
		}
		groups = append(groups, group)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	events := make([]domain.RoomEvent, 0, len(groups)*2)
	for _, group := range groups {
		input := domain.AlertInput{Source: "correlation", Fingerprint: group.ID, Status: "FIRING", Title: group.Title,
			Severity: group.Severity, ServiceName: group.Service, Environment: group.Environment}
		incident, createdEvents, createErr := createAlertIncidentTx(ctx, tx, commanderID, group.TenantID, input)
		if createErr != nil {
			return nil, createErr
		}
		events = append(events, createdEvents...)
		_, err = tx.Exec(ctx, `WITH RECURSIVE related(id) AS (
			SELECT id FROM alert_groups WHERE id=$1
			UNION ALL SELECT g.id FROM alert_groups g JOIN related r ON g.inhibited_by_group_id=r.id
		)
		UPDATE alert_groups SET incident_id=$2,state=CASE WHEN state='OPEN' THEN 'FIRING' ELSE state END,
			next_repeat_at=now()+make_interval(secs => $3),version=version+1,updated_at=now() WHERE id IN(SELECT id FROM related)`,
			group.ID, incident.ID, policy.RepeatInterval.Seconds())
		if err != nil {
			return nil, err
		}
		_, err = tx.Exec(ctx, `UPDATE correlation_decisions d SET incident_id=$2 FROM alert_groups g
			WHERE d.alert_group_id=g.id AND (g.id=$1 OR g.inhibited_by_group_id=$1)`, group.ID, incident.ID)
		if err != nil {
			return nil, err
		}
		group.IncidentID = &incident.ID
		group.State = "FIRING"
		decision := domain.CorrelationDecision{DecisionType: "NEW_GROUP", Reason: "group_wait elapsed; incident created"}
		event, appendErr := appendAlertGroupEventTx(ctx, tx, group, "alert.group.attached", decision)
		if appendErr != nil {
			return nil, appendErr
		}
		events = append(events, event)
	}

	remaining := limit - len(groups)
	if remaining > 0 {
		repeatRows, queryErr := tx.Query(ctx, `SELECT `+alertGroupColumns+` FROM alert_groups
			WHERE state='FIRING' AND incident_id IS NOT NULL AND inhibited_by_group_id IS NULL AND next_repeat_at<=now()
			ORDER BY next_repeat_at,id FOR UPDATE SKIP LOCKED LIMIT $1`, remaining)
		if queryErr != nil {
			return nil, queryErr
		}
		for repeatRows.Next() {
			group, scanErr := scanAlertGroup(repeatRows)
			if scanErr != nil {
				repeatRows.Close()
				return nil, scanErr
			}
			decision := domain.CorrelationDecision{DecisionType: "EXACT_GROUP", Reason: "repeat_interval elapsed while group is still firing"}
			event, appendErr := appendAlertGroupEventTx(ctx, tx, group, "alert.group.repeat_due", decision)
			if appendErr != nil {
				repeatRows.Close()
				return nil, appendErr
			}
			events = append(events, event)
			_, err = tx.Exec(ctx, `UPDATE alert_groups SET next_repeat_at=now()+make_interval(secs => $2),updated_at=now() WHERE id=$1`, group.ID, policy.RepeatInterval.Seconds())
			if err != nil {
				repeatRows.Close()
				return nil, err
			}
		}
		repeatRows.Close()
		if err = repeatRows.Err(); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return events, nil
}

// ListIncidentAlertGroups 只向房间成员暴露组、成员和决策，不泄漏其他租户数据。
func (s *Store) ListIncidentAlertGroups(ctx context.Context, userID, incidentID string) ([]domain.AlertGroupDetail, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+prefixedAlertGroupColumns("g")+` FROM alert_groups g
		JOIN rooms r ON r.incident_id=g.incident_id JOIN room_members rm ON rm.room_id=r.id
		WHERE g.incident_id=$1 AND rm.user_id=$2 ORDER BY g.created_at,g.id`, incidentID, userID)
	if err != nil {
		return nil, err
	}
	groups := make([]domain.AlertGroup, 0)
	for rows.Next() {
		group, scanErr := scanAlertGroup(rows)
		if scanErr != nil {
			rows.Close()
			return nil, scanErr
		}
		groups = append(groups, group)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		var allowed bool
		if err = s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM rooms r JOIN room_members rm ON rm.room_id=r.id
			WHERE r.incident_id=$1 AND rm.user_id=$2)`, incidentID, userID).Scan(&allowed); err != nil {
			return nil, err
		}
		if !allowed {
			return nil, domain.ErrNotFound
		}
	}
	details := make([]domain.AlertGroupDetail, 0, len(groups))
	for _, group := range groups {
		members, memberErr := s.listAlertGroupMembers(ctx, group.ID)
		if memberErr != nil {
			return nil, memberErr
		}
		decisions, decisionErr := s.listCorrelationDecisions(ctx, group.ID)
		if decisionErr != nil {
			return nil, decisionErr
		}
		details = append(details, domain.AlertGroupDetail{Group: group, Members: members, Decisions: decisions})
	}
	return details, nil
}

// prefixedAlertGroupColumns 为带表别名的 AlertGroup 查询生成列清单。ListIncidentAlertGroups 用它避免 JOIN 后列名冲突。
func prefixedAlertGroupColumns(alias string) string {
	return alias + `.id,` + alias + `.tenant_id,` + alias + `.group_key,` + alias + `.group_key_version,` + alias + `.generation,` +
		alias + `.state,` + alias + `.service_name,` + alias + `.environment,` + alias + `.region,` + alias + `.alert_class,` +
		alias + `.severity,` + alias + `.title,` + alias + `.alert_count,` + alias + `.incident_id,` + alias + `.inhibited_by_group_id,` +
		alias + `.window_start,` + alias + `.last_event_at,` + alias + `.state_changed_at,` + alias + `.ready_at,` +
		alias + `.next_update_at,` + alias + `.next_repeat_at,` + alias + `.version,` + alias + `.created_at,` + alias + `.updated_at`
}

// listAlertGroupMembers 列出某 AlertGroup 下的告警成员。Incident 关联详情用它展示组内每条告警。
func (s *Store) listAlertGroupMembers(ctx context.Context, groupID string) ([]domain.AlertGroupMember, error) {
	rows, err := s.pool.Query(ctx, `SELECT alert_group_id,alert_event_id,status,effective_at,created_at
		FROM alert_group_members WHERE alert_group_id=$1 ORDER BY effective_at,alert_event_id`, groupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]domain.AlertGroupMember, 0)
	for rows.Next() {
		var item domain.AlertGroupMember
		if err = rows.Scan(&item.GroupID, &item.AlertEventID, &item.Status, &item.EffectiveAt, &item.CreatedAt); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// listCorrelationDecisions 列出某 AlertGroup 的关联决策。Incident 详情用它解释为何告警被分到该组或被拓扑抑制。
func (s *Store) listCorrelationDecisions(ctx context.Context, groupID string) ([]domain.CorrelationDecision, error) {
	rows, err := s.pool.Query(ctx, `SELECT id,alert_event_id,alert_group_id,incident_id,decision_type,strategy_version,
		decision_hash,confidence,reason,features_json,created_at FROM correlation_decisions
		WHERE alert_group_id=$1 ORDER BY created_at,id`, groupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]domain.CorrelationDecision, 0)
	for rows.Next() {
		item, scanErr := scanCorrelationDecision(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
