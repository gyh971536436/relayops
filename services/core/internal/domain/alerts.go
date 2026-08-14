// alerts.go 定义标准化告警载荷和校验规则。
package domain

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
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

// AlertEnvelopeV1 是进入事件流的不可变告警契约。旧 AlertInput 只作为入口适配格式保留。
type AlertEnvelopeV1 struct {
	EventID           string         `json:"event_id"`
	IdempotencyKey    string         `json:"idempotency_key"`
	TenantID          string         `json:"tenant_id"`
	Source            string         `json:"source"`
	SourceEventID     string         `json:"source_event_id"`
	Service           string         `json:"service"`
	Environment       string         `json:"environment"`
	Region            string         `json:"region"`
	AlertClass        string         `json:"alert_class"`
	Severity          string         `json:"severity"`
	Status            string         `json:"status"`
	StartsAt          time.Time      `json:"starts_at"`
	EndsAt            *time.Time     `json:"ends_at,omitempty"`
	ReceivedAt        time.Time      `json:"received_at"`
	Labels            map[string]any `json:"labels"`
	Annotations       map[string]any `json:"annotations"`
	SchemaVersion     string         `json:"schema_version"`
	TraceID           string         `json:"trace_id"`
	LegacyFingerprint string         `json:"legacy_fingerprint,omitempty"`
}

type AlertReceipt struct {
	EventID string `json:"event_id"`
	Status  string `json:"status"`
	Created bool   `json:"created"`
}

// NormalizeAlertEnvelope 规范化 V1 信封字段的大小写与空集合，保证下游分组键稳定。
func NormalizeAlertEnvelope(input AlertEnvelopeV1) AlertEnvelopeV1 {
	input.TenantID = strings.ToLower(strings.TrimSpace(input.TenantID))
	input.Source = strings.ToLower(strings.TrimSpace(input.Source))
	input.SourceEventID = strings.TrimSpace(input.SourceEventID)
	input.Service = strings.TrimSpace(input.Service)
	input.Environment = strings.ToLower(strings.TrimSpace(input.Environment))
	input.Region = strings.ToLower(strings.TrimSpace(input.Region))
	input.AlertClass = strings.ToLower(strings.TrimSpace(input.AlertClass))
	input.Severity = strings.ToUpper(strings.TrimSpace(input.Severity))
	input.Status = strings.ToUpper(strings.TrimSpace(input.Status))
	input.SchemaVersion = strings.ToLower(strings.TrimSpace(input.SchemaVersion))
	input.TraceID = strings.ToLower(strings.TrimSpace(input.TraceID))
	input.LegacyFingerprint = strings.TrimSpace(input.LegacyFingerprint)
	if input.Labels == nil {
		input.Labels = map[string]any{}
	}
	if input.Annotations == nil {
		input.Annotations = map[string]any{}
	}
	return input
}

// ValidateAlertEnvelope 校验 V1 信封身份、时间与载荷大小，防止畸形告警进入事件流。
func ValidateAlertEnvelope(input AlertEnvelopeV1) error {
	if _, err := uuid.Parse(input.EventID); err != nil {
		return ErrInvalid
	}
	if len(input.IdempotencyKey) < 8 || len(input.IdempotencyKey) > 512 ||
		len(input.TenantID) < 1 || len(input.TenantID) > 100 ||
		len(input.Source) < 2 || len(input.Source) > 100 ||
		len(input.SourceEventID) < 3 || len(input.SourceEventID) > 300 ||
		len(input.Service) < 1 || len(input.Service) > 100 ||
		len(input.Environment) < 1 || len(input.Environment) > 50 ||
		len(input.Region) < 1 || len(input.Region) > 50 ||
		len(input.AlertClass) < 1 || len(input.AlertClass) > 100 ||
		input.SchemaVersion != "alert-envelope/v1" || !ValidSeverity(input.Severity) {
		return ErrInvalid
	}
	if input.Status != "FIRING" && input.Status != "RESOLVED" {
		return ErrInvalid
	}
	if input.StartsAt.IsZero() || input.ReceivedAt.IsZero() || input.ReceivedAt.Before(input.StartsAt.Add(-24*time.Hour)) {
		return ErrInvalid
	}
	if input.EndsAt != nil && input.EndsAt.Before(input.StartsAt) {
		return ErrInvalid
	}
	if len(input.TraceID) != 32 || input.TraceID == "00000000000000000000000000000000" {
		return ErrInvalid
	}
	for _, char := range input.TraceID {
		if !strings.ContainsRune("0123456789abcdef", char) {
			return ErrInvalid
		}
	}
	body, err := json.Marshal(input)
	if err != nil || len(body) > MaxAlertPayloadBytes {
		return ErrInvalid
	}
	return nil
}

// LegacyAlertEnvelope 将旧 Webhook 映射为 V1。旧格式没有独立 delivery ID，
// 因而以 fingerprint+status 作为事件身份；需要完整重触发语义的调用方应使用 V1 入口。
func LegacyAlertEnvelope(input AlertInput, tenant, region string, now time.Time) AlertEnvelopeV1 {
	input = NormalizeAlertInput(input)
	annotations := make(map[string]any, len(input.Annotations)+1)
	for key, value := range input.Annotations {
		annotations[key] = value
	}
	annotations["summary"] = input.Title
	sourceEventID := input.Fingerprint + ":" + strings.ToLower(input.Status)
	identity := input.Source + ":" + sourceEventID
	sum := sha256.Sum256([]byte(identity))
	trace := sha256.Sum256([]byte("trace:" + identity))
	eventID := uuid.NewSHA1(uuid.NameSpaceURL, []byte("relayops:"+identity)).String()
	return AlertEnvelopeV1{
		EventID: eventID, IdempotencyKey: fmt.Sprintf("%x", sum[:]), TenantID: tenant,
		Source: input.Source, SourceEventID: sourceEventID, Service: input.ServiceName,
		Environment: input.Environment, Region: region, AlertClass: "legacy-webhook",
		Severity: input.Severity, Status: input.Status, StartsAt: now.UTC(), ReceivedAt: now.UTC(),
		Labels: input.Labels, Annotations: annotations, SchemaVersion: "alert-envelope/v1",
		TraceID: fmt.Sprintf("%x", trace[:16]), LegacyFingerprint: input.Fingerprint,
	}
}

// ToAlertInput 把 V1 信封适配回旧 AlertInput，供同步摄入路径复用既有存储逻辑。
func (input AlertEnvelopeV1) ToAlertInput() AlertInput {
	fingerprint := input.LegacyFingerprint
	if fingerprint == "" {
		fingerprint = input.SourceEventID
	}
	title, _ := input.Annotations["summary"].(string)
	if strings.TrimSpace(title) == "" {
		title = input.Service + " " + input.AlertClass
	}
	return AlertInput{Source: input.Source, Fingerprint: fingerprint, Status: input.Status, Title: title,
		Severity: input.Severity, ServiceName: input.Service, Environment: input.Environment,
		Labels: input.Labels, Annotations: input.Annotations}
}

type AlertIngestResult struct {
	Alert           Alert       `json:"alert"`
	Incident        Incident    `json:"incident"`
	CreatedIncident bool        `json:"created_incident"`
	Changed         bool        `json:"changed"`
	Events          []RoomEvent `json:"-"`
}

// NormalizeAlertInput 规范化旧 Webhook 字段，保证指纹与状态比较一致。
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

// ValidateAlertInput 校验旧 Webhook 必填字段与状态，拒绝无法关联 Incident 的告警。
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
