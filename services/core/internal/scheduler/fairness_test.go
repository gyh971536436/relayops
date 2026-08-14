package scheduler

import (
	"testing"
	"time"
)

func TestHotTenantCannotConsumeEveryDispatch(t *testing.T) {
	now := time.Date(2026, 8, 14, 10, 0, 0, 0, time.UTC)
	candidates := []Candidate{
		{TenantID: "hot", Severity: "SEV2", EnqueuedAt: now, Weight: 1},
		{TenantID: "team-b", Severity: "SEV2", EnqueuedAt: now, Weight: 1},
		{TenantID: "team-c", Severity: "SEV2", EnqueuedAt: now, Weight: 1},
	}
	dispatched := map[string]int{}
	for range 300 {
		selected := Pick(candidates, now, 30*time.Second)
		dispatched[candidates[selected].TenantID]++
		candidates[selected] = Advance(candidates[selected])
	}
	for _, tenant := range []string{"hot", "team-b", "team-c"} {
		if dispatched[tenant] != 100 {
			t.Fatalf("tenant %s received %d/300 dispatches: %v", tenant, dispatched[tenant], dispatched)
		}
	}
}

func TestAgedNormalTenantEventuallyPrecedesFreshSEV1(t *testing.T) {
	now := time.Date(2026, 8, 14, 10, 0, 0, 0, time.UTC)
	candidates := []Candidate{
		{TenantID: "fresh-sev1", Severity: "SEV1", EnqueuedAt: now, Weight: 1},
		{TenantID: "waiting-sev3", Severity: "SEV3", EnqueuedAt: now.Add(-15 * time.Minute), Weight: 1},
	}
	if selected := Pick(candidates, now, 30*time.Second); candidates[selected].TenantID != "waiting-sev3" {
		t.Fatalf("aging did not prevent starvation: selected=%s", candidates[selected].TenantID)
	}
}
