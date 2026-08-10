package domain

import "testing"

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
