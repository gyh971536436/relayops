// correlation.go 定义告警分组、成员和可解释关联决策契约。
package domain

import (
	"encoding/json"
	"time"
)

type CorrelationPolicy struct {
	StrategyVersion string        `json:"strategy_version"`
	SelectedLabels  []string      `json:"selected_labels"`
	GroupWait       time.Duration `json:"-"`
	GroupInterval   time.Duration `json:"-"`
	RepeatInterval  time.Duration `json:"-"`
	TopologyWindow  time.Duration `json:"-"`
}

type AlertGroup struct {
	ID                 string     `json:"id"`
	TenantID           string     `json:"tenant_id"`
	GroupKey           string     `json:"group_key"`
	GroupKeyVersion    string     `json:"group_key_version"`
	Generation         int        `json:"generation"`
	State              string     `json:"state"`
	Service            string     `json:"service"`
	Environment        string     `json:"environment"`
	Region             string     `json:"region"`
	AlertClass         string     `json:"alert_class"`
	Severity           string     `json:"severity"`
	Title              string     `json:"title"`
	AlertCount         int64      `json:"alert_count"`
	IncidentID         *string    `json:"incident_id,omitempty"`
	InhibitedByGroupID *string    `json:"inhibited_by_group_id,omitempty"`
	WindowStart        time.Time  `json:"window_start"`
	LastEventAt        time.Time  `json:"last_event_at"`
	StateChangedAt     time.Time  `json:"state_changed_at"`
	ReadyAt            time.Time  `json:"ready_at"`
	NextUpdateAt       time.Time  `json:"next_update_at"`
	NextRepeatAt       *time.Time `json:"next_repeat_at,omitempty"`
	Version            int64      `json:"version"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

type AlertGroupMember struct {
	GroupID      string    `json:"group_id"`
	AlertEventID string    `json:"alert_event_id"`
	Status       string    `json:"status"`
	EffectiveAt  time.Time `json:"effective_at"`
	CreatedAt    time.Time `json:"created_at"`
}

type CorrelationDecision struct {
	ID              string          `json:"id"`
	AlertEventID    string          `json:"alert_event_id"`
	AlertGroupID    string          `json:"alert_group_id"`
	IncidentID      *string         `json:"incident_id,omitempty"`
	DecisionType    string          `json:"decision_type"`
	StrategyVersion string          `json:"strategy_version"`
	DecisionHash    string          `json:"decision_hash"`
	Confidence      float64         `json:"confidence"`
	Reason          string          `json:"reason"`
	Features        json.RawMessage `json:"features"`
	CreatedAt       time.Time       `json:"created_at"`
}

type AlertGroupDetail struct {
	Group     AlertGroup            `json:"group"`
	Members   []AlertGroupMember    `json:"members"`
	Decisions []CorrelationDecision `json:"decisions"`
}

type AlertCorrelationResult struct {
	Group    AlertGroup          `json:"group"`
	Decision CorrelationDecision `json:"decision"`
	Events   []RoomEvent         `json:"-"`
}
