// alerts.go 定义标准化告警载荷和校验规则。
package domain

import (
	"encoding/json"
	"strings"
	"time"
)

const MaxAlertPayloadBytes = 64 << 10

type Alert struct {
	ID          string          `json:"id"`
	Source      string          `json:"source"`
	Fingerprint string          `json:"fingerprint"`
	Status      string          `json:"status"`
	ServiceName string          `json:"service_name"`
	Environment string          `json:"environment"`
	Severity    string          `json:"severity"`
	Title       string          `json:"title"`
	Labels      json.RawMessage `json:"labels"`
	Annotations json.RawMessage `json:"annotations"`
	RawPayload  json.RawMessage `json:"-"`
	IncidentID  string          `json:"incident_id"`
	FirstSeenAt time.Time       `json:"first_seen_at"`
	LastSeenAt  time.Time       `json:"last_seen_at"`
	ResolvedAt  *time.Time      `json:"resolved_at,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

type AlertInput struct {
	Source      string         `json:"source"`
	Fingerprint string         `json:"fingerprint"`
	Status      string         `json:"status"`
	Title       string         `json:"title"`
	Severity    string         `json:"severity"`
	ServiceName string         `json:"service_name"`
	Environment string         `json:"environment"`
	Labels      map[string]any `json:"labels,omitempty"`
	Annotations map[string]any `json:"annotations,omitempty"`
}

type AlertIngestResult struct {
	Alert           Alert       `json:"alert"`
	Incident        Incident    `json:"incident"`
	CreatedIncident bool        `json:"created_incident"`
	Changed         bool        `json:"changed"`
	Events          []RoomEvent `json:"-"`
}

func NormalizeAlertInput(input AlertInput) AlertInput {
	input.Source = strings.ToLower(strings.TrimSpace(input.Source))
	input.Fingerprint = strings.TrimSpace(input.Fingerprint)
	input.Status = strings.ToUpper(strings.TrimSpace(input.Status))
	input.Title = strings.TrimSpace(input.Title)
	input.Severity = strings.ToUpper(strings.TrimSpace(input.Severity))
	input.ServiceName = strings.TrimSpace(input.ServiceName)
	input.Environment = strings.ToLower(strings.TrimSpace(input.Environment))
	return input
}

func ValidateAlertInput(input AlertInput) error {
	if len(input.Source) < 2 || len(input.Source) > 100 ||
		len(input.Fingerprint) < 3 || len(input.Fingerprint) > 300 ||
		len(input.Title) < 3 || len(input.Title) > 200 ||
		len(input.ServiceName) < 1 || len(input.ServiceName) > 100 ||
		len(input.Environment) < 1 || len(input.Environment) > 50 ||
		!ValidSeverity(input.Severity) {
		return ErrInvalid
	}
	if input.Status != "FIRING" && input.Status != "RESOLVED" {
		return ErrInvalid
	}
	return nil
}
