package domain

import "testing"

func TestIncidentTransitions(t *testing.T) {
	tests := []struct {
		from, to string
		want     bool
	}{
		{"TRIGGERED", "INVESTIGATING", true},
		{"TRIGGERED", "RESOLVED", false},
		{"MITIGATING", "MONITORING", true},
		{"CLOSED", "INVESTIGATING", false},
	}
	for _, tt := range tests {
		if got := CanTransition(tt.from, tt.to); got != tt.want {
			t.Fatalf("CanTransition(%q, %q) = %v, want %v", tt.from, tt.to, got, tt.want)
		}
	}
}
