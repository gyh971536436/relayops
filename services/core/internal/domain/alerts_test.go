package domain

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestValidateAlertInput(t *testing.T) {
	valid := NormalizeAlertInput(AlertInput{
		Source: " Demo-Alertmanager ", Fingerprint: "order:v42:5xx", Status: "firing",
		Title: "order-service error rate", Severity: "sev1", ServiceName: "order-service", Environment: "STAGING",
	})
	if err := ValidateAlertInput(valid); err != nil {
		t.Fatalf("valid alert rejected: %v", err)
	}
	if valid.Source != "demo-alertmanager" || valid.Status != "FIRING" || valid.Environment != "staging" {
		t.Fatalf("alert was not normalized: %#v", valid)
	}

	invalid := valid
	invalid.Status = "UNKNOWN"
	if err := ValidateAlertInput(invalid); err != ErrInvalid {
		t.Fatalf("invalid status should be rejected, got %v", err)
	}
}

func TestValidateAndConvertAlertEnvelope(t *testing.T) {
	now := time.Now().UTC()
	envelope := NormalizeAlertEnvelope(AlertEnvelopeV1{
		EventID: uuid.NewString(), IdempotencyKey: "stable-key", TenantID: " Tenant-A ", Source: " Demo ",
		SourceEventID: "event-1", Service: "order", Environment: "STAGING", Region: "LOCAL",
		AlertClass: "High-5XX", Severity: "sev1", Status: "firing", StartsAt: now, ReceivedAt: now,
		SchemaVersion: "ALERT-ENVELOPE/V1", TraceID: "0123456789ABCDEF0123456789ABCDEF",
		Annotations: map[string]any{"summary": "order error rate high"},
	})
	if err := ValidateAlertEnvelope(envelope); err != nil {
		t.Fatalf("valid envelope rejected: %v", err)
	}
	if envelope.TenantID != "tenant-a" || envelope.Environment != "staging" || envelope.AlertClass != "high-5xx" {
		t.Fatalf("envelope was not normalized: %#v", envelope)
	}
	converted := envelope.ToAlertInput()
	if converted.Fingerprint != "event-1" || converted.Title != "order error rate high" {
		t.Fatalf("unexpected compatibility mapping: %#v", converted)
	}
	envelope.TraceID = "00000000000000000000000000000000"
	if err := ValidateAlertEnvelope(envelope); err != ErrInvalid {
		t.Fatalf("zero trace id accepted: %v", err)
	}
}

func TestLegacyAlertEnvelopeIsDeterministicAndPreservesTitle(t *testing.T) {
	now := time.Date(2026, 8, 14, 8, 0, 0, 0, time.UTC)
	input := AlertInput{Source: "demo", Fingerprint: "order:5xx", Status: "FIRING", Title: "order error rate high",
		Severity: "SEV1", ServiceName: "order", Environment: "staging"}
	first := NormalizeAlertEnvelope(LegacyAlertEnvelope(input, "default", "local", now))
	second := NormalizeAlertEnvelope(LegacyAlertEnvelope(input, "default", "local", now.Add(time.Minute)))
	if first.EventID != second.EventID || first.IdempotencyKey != second.IdempotencyKey {
		t.Fatal("legacy retry did not preserve event identity")
	}
	if got := first.ToAlertInput().Title; got != input.Title {
		t.Fatalf("title=%q", got)
	}
	if err := ValidateAlertEnvelope(first); err != nil {
		t.Fatalf("legacy envelope invalid: %v", err)
	}
}
