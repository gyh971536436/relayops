// collaboration.go 负责团队归属、Incident 参与者授权和可恢复的升级策略。
package storage

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

const participantColumns = `p.incident_id,p.user_id,u.email,u.display_name,p.role,p.source,p.invited_by,p.joined_at,p.updated_at`

// validParticipantRole 判断角色是否属于 COMMANDER/RESPONDER/OBSERVER。成员变更接口用它拒绝非法角色。
func validParticipantRole(role string) bool {
	return role == "COMMANDER" || role == "RESPONDER" || role == "OBSERVER"
}

// CanManageParticipants 把授权决策留在后端：系统管理员或当前 Incident Commander 才能改成员。
func CanManageParticipants(systemRole, participantRole string) bool {
	return systemRole == "ADMIN" || participantRole == "COMMANDER"
}

// EnsureDemoCollaboration 创建最小但完整的团队目录；它不是注册或企业 IAM。
func (s *Store) EnsureDemoCollaboration(ctx context.Context, demoEmail string) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var demoID, passwordHash string
	if err = tx.QueryRow(ctx, `SELECT id,password_hash FROM users WHERE email=lower($1)`, demoEmail).Scan(&demoID, &passwordHash); err != nil {
		return translate(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO users(email,display_name,password_hash,system_role) VALUES
		('responder@relayops.local','Maya Zhou',$1,'RESPONDER'),
		('observer@relayops.local','Noah Wang',$1,'VIEWER')
		ON CONFLICT(email) DO NOTHING`, passwordHash)
	if err != nil {
		return err
	}
	var commerceID, platformID string
	if err = tx.QueryRow(ctx, `INSERT INTO teams(tenant_id,slug,display_name) VALUES('default','commerce-oncall','Commerce On-call')
		ON CONFLICT(tenant_id,slug) DO UPDATE SET display_name=EXCLUDED.display_name RETURNING id`).Scan(&commerceID); err != nil {
		return err
	}
	if err = tx.QueryRow(ctx, `INSERT INTO teams(tenant_id,slug,display_name) VALUES('default','platform','Platform Engineering')
		ON CONFLICT(tenant_id,slug) DO UPDATE SET display_name=EXCLUDED.display_name RETURNING id`).Scan(&platformID); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO team_members(team_id,user_id,role)
		SELECT $1,id,CASE email WHEN lower($2) THEN 'LEAD' WHEN 'responder@relayops.local' THEN 'ON_CALL' ELSE 'MEMBER' END
		FROM users WHERE email IN(lower($2),'responder@relayops.local','observer@relayops.local')
		ON CONFLICT(team_id,user_id) DO UPDATE SET role=EXCLUDED.role,active=true`, commerceID, demoEmail)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO team_members(team_id,user_id,role) VALUES($1,$2,'LEAD')
		ON CONFLICT(team_id,user_id) DO UPDATE SET role='LEAD',active=true`, platformID, demoID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO service_ownership(tenant_id,service_pattern,environment_pattern,team_id,priority) VALUES
		('default','order-service','*',$1,10),('default','*','*',$2,1000) ON CONFLICT DO NOTHING`, commerceID, platformID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO routing_rules(tenant_pattern,service_pattern,environment_pattern,severity_pattern,team_id,priority)
		SELECT 'default','order-service','*','*',$1::uuid,10 WHERE NOT EXISTS (
			SELECT 1 FROM routing_rules WHERE tenant_pattern='default' AND service_pattern='order-service' AND environment_pattern='*' AND severity_pattern='*' AND team_id=$1::uuid)`, commerceID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO routing_rules(tenant_pattern,service_pattern,environment_pattern,severity_pattern,team_id,priority)
		SELECT '*','*','*','*',$1::uuid,1000 WHERE NOT EXISTS (
			SELECT 1 FROM routing_rules WHERE tenant_pattern='*' AND service_pattern='*' AND environment_pattern='*' AND severity_pattern='*' AND team_id=$1::uuid)`, platformID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO escalation_policies(team_id,severity,after_seconds,target_team_id,action)
		SELECT $1::uuid,'SEV1',0,$2::uuid,'ADD_TEAM' WHERE NOT EXISTS (
			SELECT 1 FROM escalation_policies WHERE team_id=$1::uuid AND severity='SEV1' AND after_seconds=0 AND target_team_id=$2::uuid AND action='ADD_TEAM')`, commerceID, platformID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO escalation_policies(team_id,severity,after_seconds,target_team_id,action)
		SELECT $1::uuid,'SEV2',900,NULL,'NOTIFY_LEAD' WHERE NOT EXISTS (
			SELECT 1 FROM escalation_policies WHERE team_id=$1::uuid AND severity='SEV2' AND after_seconds=900 AND action='NOTIFY_LEAD')`, commerceID); err != nil {
		return err
	}
	// 升级已有数据库时，旧 Incident 已在迁移中回填成员，但还没有团队归属；这里在种子团队可用后补齐。
	if _, err = tx.Exec(ctx, `INSERT INTO incident_assignments(incident_id,tenant_id,owner_team_id,routing_reason)
		SELECT i.id,'default',CASE WHEN i.service_name='order-service' THEN $1::uuid ELSE $2::uuid END,
			jsonb_build_object('strategy','demo-backfill-v1','service',i.service_name,'environment',i.environment,'severity',i.severity)
		FROM incidents i LEFT JOIN incident_assignments a ON a.incident_id=i.id WHERE a.incident_id IS NULL`, commerceID, platformID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO incident_participants(incident_id,user_id,role,source)
		SELECT a.incident_id,tm.user_id,CASE WHEN tm.role='MEMBER' THEN 'OBSERVER' ELSE 'RESPONDER' END,'ROUTING'
		FROM incident_assignments a JOIN team_members tm ON tm.team_id=a.owner_team_id AND tm.active
		ON CONFLICT(incident_id,user_id) DO NOTHING`); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO room_members(room_id,user_id,role)
		SELECT r.id,p.user_id,CASE WHEN p.role='COMMANDER' THEN 'COMMANDER' ELSE 'MEMBER' END
		FROM incident_participants p JOIN rooms r ON r.incident_id=p.incident_id
		ON CONFLICT(room_id,user_id) DO NOTHING`); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// assignIncidentTx 在创建事务内固化团队与成员，避免先建房间后授权造成短暂无负责人窗口。
func assignIncidentTx(ctx context.Context, tx pgx.Tx, tenantID string, incident domain.Incident, creatorID string) (domain.RoomEvent, error) {
	if strings.TrimSpace(tenantID) == "" {
		tenantID = "default"
	}
	var ruleID *string
	var teamID, teamSlug, teamName string
	err := tx.QueryRow(ctx, `SELECT rr.id,t.id,t.slug,t.display_name FROM routing_rules rr JOIN teams t ON t.id=rr.team_id
		WHERE rr.enabled AND rr.tenant_pattern IN($1,'*') AND rr.service_pattern IN($2,'*')
		AND rr.environment_pattern IN($3,'*') AND rr.severity_pattern IN($4,'*')
		ORDER BY rr.priority,
			(rr.tenant_pattern=$1)::int+(rr.service_pattern=$2)::int+(rr.environment_pattern=$3)::int+(rr.severity_pattern=$4)::int DESC,
			rr.id LIMIT 1`, tenantID, incident.ServiceName, incident.Environment, incident.Severity).
		Scan(&ruleID, &teamID, &teamSlug, &teamName)
	if err != nil {
		return domain.RoomEvent{}, translate(err)
	}
	reason, _ := json.Marshal(map[string]any{"strategy": "priority-most-specific-v1", "tenant": tenantID, "service": incident.ServiceName, "environment": incident.Environment, "severity": incident.Severity})
	if _, err = tx.Exec(ctx, `INSERT INTO incident_assignments(incident_id,tenant_id,owner_team_id,routing_rule_id,routing_reason)
		VALUES($1,$2,$3,$4,$5)`, incident.ID, tenantID, teamID, ruleID, reason); err != nil {
		return domain.RoomEvent{}, err
	}
	if err = upsertParticipantTx(ctx, tx, incident.ID, incident.RoomID, creatorID, "COMMANDER", "CREATOR", nil); err != nil {
		return domain.RoomEvent{}, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO incident_agent_participants(incident_id,agent_key,display_name,role)
		VALUES($1,'coordinator','AI Coordinator','INVESTIGATOR') ON CONFLICT DO NOTHING`, incident.ID); err != nil {
		return domain.RoomEvent{}, err
	}
	if err = addTeamParticipantsTx(ctx, tx, incident.ID, incident.RoomID, teamID); err != nil {
		return domain.RoomEvent{}, err
	}
	rows, err := tx.Query(ctx, `SELECT id,after_seconds,target_team_id,target_user_id,action FROM escalation_policies
		WHERE team_id=$1 AND severity=$2 ORDER BY after_seconds,id`, teamID, incident.Severity)
	if err != nil {
		return domain.RoomEvent{}, err
	}
	type policy struct {
		id         string
		after      int
		team, user *string
		action     string
	}
	policies := make([]policy, 0)
	for rows.Next() {
		var p policy
		if err = rows.Scan(&p.id, &p.after, &p.team, &p.user, &p.action); err != nil {
			rows.Close()
			return domain.RoomEvent{}, err
		}
		policies = append(policies, p)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return domain.RoomEvent{}, err
	}
	for _, p := range policies {
		if p.after == 0 {
			if p.team != nil {
				err = addTeamParticipantsTx(ctx, tx, incident.ID, incident.RoomID, *p.team)
			} else if p.user != nil {
				err = upsertParticipantTx(ctx, tx, incident.ID, incident.RoomID, *p.user, "RESPONDER", "ROUTING", nil)
			}
			if err != nil {
				return domain.RoomEvent{}, err
			}
			continue
		}
		if _, err = tx.Exec(ctx, `INSERT INTO incident_escalations(incident_id,policy_id,due_at)
			VALUES($1,$2,now()+make_interval(secs=>$3)) ON CONFLICT DO NOTHING`, incident.ID, p.id, p.after); err != nil {
			return domain.RoomEvent{}, err
		}
	}
	payload, _ := json.Marshal(map[string]any{"tenant_id": tenantID, "owner_team_id": teamID, "team_slug": teamSlug, "team_name": teamName, "rule_id": ruleID, "reason": json.RawMessage(reason)})
	return appendEventTx(ctx, tx, incident.RoomID, "incident.routed", "SYSTEM", nil, nil, payload)
}

// addTeamParticipantsTx 把团队在岗成员写入 Incident 参与者与房间成员。路由和升级路径用它一次性授权整队进入作战房间。
func addTeamParticipantsTx(ctx context.Context, tx pgx.Tx, incidentID, roomID, teamID string) error {
	rows, err := tx.Query(ctx, `SELECT user_id,role FROM team_members WHERE team_id=$1 AND active ORDER BY user_id`, teamID)
	if err != nil {
		return err
	}
	type member struct{ id, role string }
	members := make([]member, 0)
	for rows.Next() {
		var m member
		if err = rows.Scan(&m.id, &m.role); err != nil {
			rows.Close()
			return err
		}
		members = append(members, m)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, m := range members {
		role := "RESPONDER"
		if m.role == "MEMBER" {
			role = "OBSERVER"
		}
		if err = upsertParticipantTx(ctx, tx, incidentID, roomID, m.id, role, "ROUTING", nil); err != nil {
			return err
		}
	}
	return nil
}

// upsertParticipantTx 幂等写入 Incident 参与者并同步房间成员。创建者与 Commander 角色不会被后续路由降级。
func upsertParticipantTx(ctx context.Context, tx pgx.Tx, incidentID, roomID, userID, role, source string, invitedBy *string) error {
	_, err := tx.Exec(ctx, `INSERT INTO incident_participants(incident_id,user_id,role,source,invited_by)
		VALUES($1,$2,$3,$4,$5) ON CONFLICT(incident_id,user_id) DO UPDATE SET
		role=CASE WHEN incident_participants.role='COMMANDER' THEN 'COMMANDER' ELSE EXCLUDED.role END,
		source=CASE WHEN incident_participants.source='CREATOR' THEN 'CREATOR' ELSE EXCLUDED.source END,
		invited_by=COALESCE(incident_participants.invited_by,EXCLUDED.invited_by),updated_at=now()`, incidentID, userID, role, source, invitedBy)
	if err != nil {
		return err
	}
	roomRole := "MEMBER"
	if role == "COMMANDER" {
		roomRole = "COMMANDER"
	}
	_, err = tx.Exec(ctx, `INSERT INTO room_members(room_id,user_id,role) VALUES($1,$2,$3)
		ON CONFLICT(room_id,user_id) DO UPDATE SET role=CASE WHEN room_members.role='COMMANDER' THEN 'COMMANDER' ELSE EXCLUDED.role END`, roomID, userID, roomRole)
	return err
}

// scanParticipant 将查询行映射为 IncidentParticipant。协作查询与成员变更后回读共用它。
func scanParticipant(row pgx.Row) (domain.IncidentParticipant, error) {
	var p domain.IncidentParticipant
	err := row.Scan(&p.IncidentID, &p.UserID, &p.Email, &p.DisplayName, &p.Role, &p.Source, &p.InvitedBy, &p.JoinedAt, &p.UpdatedAt)
	return p, err
}

// GetIncidentCollaboration 返回房间成员可见的归属团队、参与者与 Agent 席位。前端用它展示谁在负责这次 Incident。
func (s *Store) GetIncidentCollaboration(ctx context.Context, userID, incidentID string) (domain.IncidentCollaboration, error) {
	var result domain.IncidentCollaboration
	err := s.pool.QueryRow(ctx, `SELECT a.incident_id,a.tenant_id,a.owner_team_id,t.slug,t.display_name,a.routing_rule_id,a.routing_reason,a.assigned_at
		FROM incident_assignments a JOIN teams t ON t.id=a.owner_team_id
		JOIN incident_participants viewer ON viewer.incident_id=a.incident_id AND viewer.user_id=$1 WHERE a.incident_id=$2`, userID, incidentID).
		Scan(&result.Assignment.IncidentID, &result.Assignment.TenantID, &result.Assignment.OwnerTeamID, &result.Assignment.TeamSlug,
			&result.Assignment.TeamName, &result.Assignment.RoutingRule, &result.Assignment.RoutingReason, &result.Assignment.AssignedAt)
	if err != nil {
		return result, translate(err)
	}
	rows, err := s.pool.Query(ctx, `SELECT `+participantColumns+` FROM incident_participants p JOIN users u ON u.id=p.user_id
		WHERE p.incident_id=$1 ORDER BY CASE p.role WHEN 'COMMANDER' THEN 1 WHEN 'RESPONDER' THEN 2 ELSE 3 END,p.joined_at,p.user_id`, incidentID)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		participant, scanErr := scanParticipant(rows)
		if scanErr != nil {
			return result, scanErr
		}
		result.Participants = append(result.Participants, participant)
	}
	if err = rows.Err(); err != nil {
		return result, err
	}
	agentRows, err := s.pool.Query(ctx, `SELECT agent_key,display_name,role,joined_at FROM incident_agent_participants WHERE incident_id=$1 ORDER BY joined_at,agent_key`, incidentID)
	if err != nil {
		return result, err
	}
	defer agentRows.Close()
	for agentRows.Next() {
		var agent domain.IncidentAgent
		if err = agentRows.Scan(&agent.AgentKey, &agent.DisplayName, &agent.Role, &agent.JoinedAt); err != nil {
			return result, err
		}
		result.Agents = append(result.Agents, agent)
	}
	return result, agentRows.Err()
}

// participantActorRoleTx 锁定 Incident 作为成员变更的房间级互斥点。
// 这既允许非成员系统管理员救援，也避免两个 Commander 并发退出后留下零负责人。
func participantActorRoleTx(ctx context.Context, tx pgx.Tx, incidentID string, actor domain.User) (string, string, error) {
	var roomID, role string
	err := tx.QueryRow(ctx, `SELECT r.id,COALESCE(p.role,'') FROM incidents i JOIN rooms r ON r.incident_id=i.id
		LEFT JOIN incident_participants p ON p.incident_id=i.id AND p.user_id=$2
		WHERE i.id=$1 FOR UPDATE OF i`, incidentID, actor.ID).Scan(&roomID, &role)
	return roomID, role, translate(err)
}

// AddParticipant 由管理员或 Commander 邀请成员进入 Incident，并写入房间事件。被邀请者随即获得房间访问权。
func (s *Store) AddParticipant(ctx context.Context, actor domain.User, incidentID string, input domain.ParticipantInput) (domain.IncidentParticipant, domain.RoomEvent, error) {
	input.Role = strings.ToUpper(strings.TrimSpace(input.Role))
	if input.UserID == "" || !validParticipantRole(input.Role) {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, domain.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	roomID, actorRole, err := participantActorRoleTx(ctx, tx, incidentID, actor)
	if err != nil || !CanManageParticipants(actor.SystemRole, actorRole) {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, domain.ErrForbidden
	}
	if err = upsertParticipantTx(ctx, tx, incidentID, roomID, input.UserID, input.Role, "INVITED", &actor.ID); err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, translate(err)
	}
	payload, _ := json.Marshal(map[string]any{"user_id": input.UserID, "role": input.Role})
	event, err := appendEventTx(ctx, tx, roomID, "incident.participant_added", "USER", &actor.ID, nil, payload)
	if err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, err
	}
	participant, err := scanParticipant(tx.QueryRow(ctx, `SELECT `+participantColumns+` FROM incident_participants p JOIN users u ON u.id=p.user_id WHERE p.incident_id=$1 AND p.user_id=$2`, incidentID, input.UserID))
	if err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, translate(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, err
	}
	return participant, event, nil
}

// UpdateParticipantRole 变更成员角色并同步房间权限，禁止降级最后一名 Commander。协作面板用它调整指挥/响应/观察分工。
func (s *Store) UpdateParticipantRole(ctx context.Context, actor domain.User, incidentID, userID, role string) (domain.IncidentParticipant, domain.RoomEvent, error) {
	role = strings.ToUpper(strings.TrimSpace(role))
	if !validParticipantRole(role) {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, domain.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	roomID, actorRole, err := participantActorRoleTx(ctx, tx, incidentID, actor)
	if err != nil || !CanManageParticipants(actor.SystemRole, actorRole) {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, domain.ErrForbidden
	}
	var previous string
	if err = tx.QueryRow(ctx, `SELECT role FROM incident_participants WHERE incident_id=$1 AND user_id=$2 FOR UPDATE`, incidentID, userID).Scan(&previous); err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, translate(err)
	}
	if previous == "COMMANDER" && role != "COMMANDER" {
		var commanders int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM incident_participants WHERE incident_id=$1 AND role='COMMANDER'`, incidentID).Scan(&commanders); err != nil {
			return domain.IncidentParticipant{}, domain.RoomEvent{}, err
		}
		if commanders <= 1 {
			return domain.IncidentParticipant{}, domain.RoomEvent{}, domain.ErrConflict
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE incident_participants SET role=$3,source='INVITED',invited_by=$4,updated_at=now()
		WHERE incident_id=$1 AND user_id=$2`, incidentID, userID, role, actor.ID); err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, translate(err)
	}
	roomRole := "MEMBER"
	if role == "COMMANDER" {
		roomRole = "COMMANDER"
	}
	if _, err = tx.Exec(ctx, `UPDATE room_members SET role=$3 WHERE room_id=$1 AND user_id=$2`, roomID, userID, roomRole); err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, err
	}
	payload, _ := json.Marshal(map[string]any{"user_id": userID, "role": role})
	event, err := appendEventTx(ctx, tx, roomID, "incident.participant_role_changed", "USER", &actor.ID, nil, payload)
	if err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, err
	}
	participant, err := scanParticipant(tx.QueryRow(ctx, `SELECT `+participantColumns+` FROM incident_participants p JOIN users u ON u.id=p.user_id WHERE p.incident_id=$1 AND p.user_id=$2`, incidentID, userID))
	if err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, translate(err)
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.IncidentParticipant{}, domain.RoomEvent{}, err
	}
	return participant, event, nil
}

// RemoveParticipant 移除 Incident 参与者与房间成员，禁止移除最后一名 Commander。协作面板用它回收访问权。
func (s *Store) RemoveParticipant(ctx context.Context, actor domain.User, incidentID, userID string) (domain.RoomEvent, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	roomID, actorRole, err := participantActorRoleTx(ctx, tx, incidentID, actor)
	if err != nil || !CanManageParticipants(actor.SystemRole, actorRole) {
		return domain.RoomEvent{}, domain.ErrForbidden
	}
	var targetRole string
	if err = tx.QueryRow(ctx, `SELECT role FROM incident_participants WHERE incident_id=$1 AND user_id=$2 FOR UPDATE`, incidentID, userID).Scan(&targetRole); err != nil {
		return domain.RoomEvent{}, translate(err)
	}
	if targetRole == "COMMANDER" {
		var commanders int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM incident_participants WHERE incident_id=$1 AND role='COMMANDER'`, incidentID).Scan(&commanders); err != nil {
			return domain.RoomEvent{}, err
		}
		if commanders <= 1 {
			return domain.RoomEvent{}, domain.ErrConflict
		}
	}
	if _, err = tx.Exec(ctx, `DELETE FROM incident_participants WHERE incident_id=$1 AND user_id=$2`, incidentID, userID); err != nil {
		return domain.RoomEvent{}, err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM room_members WHERE room_id=$1 AND user_id=$2`, roomID, userID); err != nil {
		return domain.RoomEvent{}, err
	}
	payload, _ := json.Marshal(map[string]any{"user_id": userID, "previous_role": targetRole})
	event, err := appendEventTx(ctx, tx, roomID, "incident.participant_removed", "USER", &actor.ID, nil, payload)
	if err != nil {
		return domain.RoomEvent{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.RoomEvent{}, err
	}
	return event, nil
}

// ProcessDueEscalations 用 SKIP LOCKED 支持多个 Core 并行抢占，且事件与成员变更同事务提交。
func (s *Store) ProcessDueEscalations(ctx context.Context, limit int) ([]domain.RoomEvent, error) {
	if limit < 1 || limit > 100 {
		limit = 20
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT ie.id,ie.incident_id,r.id,p.team_id,p.target_team_id,p.target_user_id,p.action
		FROM incident_escalations ie JOIN escalation_policies p ON p.id=ie.policy_id JOIN rooms r ON r.incident_id=ie.incident_id
		JOIN incidents i ON i.id=ie.incident_id WHERE ie.status='PENDING' AND ie.due_at<=now()
		AND i.status NOT IN('RESOLVED','CLOSED') ORDER BY ie.due_at,ie.id FOR UPDATE OF ie SKIP LOCKED LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	type due struct {
		id, incidentID, roomID, policyTeamID, action string
		teamID, userID                               *string
	}
	items := make([]due, 0)
	for rows.Next() {
		var item due
		if err = rows.Scan(&item.id, &item.incidentID, &item.roomID, &item.policyTeamID, &item.teamID, &item.userID, &item.action); err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, item)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	events := make([]domain.RoomEvent, 0, len(items))
	for _, item := range items {
		if item.teamID != nil {
			err = addTeamParticipantsTx(ctx, tx, item.incidentID, item.roomID, *item.teamID)
		} else if item.userID != nil {
			err = upsertParticipantTx(ctx, tx, item.incidentID, item.roomID, *item.userID, "RESPONDER", "ROUTING", nil)
		} else if item.action == "NOTIFY_LEAD" {
			var leadID string
			err = tx.QueryRow(ctx, `SELECT user_id FROM team_members WHERE team_id=$1 AND role='LEAD' AND active ORDER BY user_id LIMIT 1`, item.policyTeamID).Scan(&leadID)
			if err == nil {
				err = upsertParticipantTx(ctx, tx, item.incidentID, item.roomID, leadID, "RESPONDER", "ROUTING", nil)
			}
		}
		if err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `UPDATE incident_escalations SET status='APPLIED',applied_at=now() WHERE id=$1`, item.id); err != nil {
			return nil, err
		}
		payload, _ := json.Marshal(map[string]any{"escalation_id": item.id, "action": item.action, "target_team_id": item.teamID, "target_user_id": item.userID})
		event, appendErr := appendEventTx(ctx, tx, item.roomID, "incident.escalated", "SYSTEM", nil, nil, payload)
		if appendErr != nil {
			return nil, appendErr
		}
		events = append(events, event)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return events, nil
}
