package correlation

import (
	"testing"
	"time"

	"github.com/relayops/relayops/services/core/internal/domain"
)

func envelope(service, status string, starts time.Time) domain.AlertEnvelopeV1 {
	return domain.AlertEnvelopeV1{TenantID: "tenant-a", Environment: "staging", Region: "sg", Service: service,
		AlertClass: "timeout", Status: status, StartsAt: starts, Labels: map[string]any{"instance": "pod-1", "cluster": "blue"}}
}

func TestGroupKeyIgnoresUnselectedInstance(t *testing.T) {
	policy := domain.CorrelationPolicy{StrategyVersion: "v1", SelectedLabels: []string{"cluster"}}
	first := envelope("order", "FIRING", time.Now())
	second := first
	second.Labels = map[string]any{"instance": "pod-2", "cluster": "blue"}
	if BuildGroupKey(first, policy).Hash != BuildGroupKey(second, policy).Hash {
		t.Fatal("instance leaked into group key")
	}
	second.Labels["cluster"] = "green"
	if BuildGroupKey(first, policy).Hash == BuildGroupKey(second, policy).Hash {
		t.Fatal("selected label did not affect group key")
	}
}

func TestResolvedEffectiveTimePreventsLateFiringReopen(t *testing.T) {
	start := time.Date(2026, 8, 14, 8, 0, 0, 0, time.UTC)
	end := start.Add(time.Minute)
	resolved := envelope("order", "RESOLVED", start)
	resolved.EndsAt = &end
	state, changedAt, late := NextState("OPEN", start, resolved)
	if state != "RESOLVED" || late {
		t.Fatalf("state=%s late=%v", state, late)
	}
	firing := envelope("order", "FIRING", start)
	state, _, late = NextState(state, changedAt, firing)
	if state != "RESOLVED" || !late {
		t.Fatalf("late firing reopened group: state=%s late=%v", state, late)
	}
}

func TestDecisionHashIsStable(t *testing.T) {
	first := DecisionHash("event", "group", "EXACT_GROUP", "v1")
	if first != DecisionHash("event", "group", "EXACT_GROUP", "v1") || len(first) != 64 {
		t.Fatal("unstable decision hash")
	}
}
