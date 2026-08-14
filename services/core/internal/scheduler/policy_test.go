package scheduler

import (
	"testing"
	"time"
)

func TestAdmissionDegradesAndProtectsCapacity(t *testing.T) {
	policy := Policy{GlobalActive: 100, TenantActive: 20, GlobalQueue: 500, TenantQueue: 100}
	if got := Admit(policy, "SEV1", Snapshot{GlobalActive: 95}); !got.Admitted || got.Level != "CRITICAL" {
		t.Fatalf("SEV1 should enter critical queue: %+v", got)
	}
	if got := Admit(policy, "SEV3", Snapshot{GlobalActive: 95}); got.Admitted || got.Level != "CRITICAL" {
		t.Fatalf("SEV3 should shed during critical overload: %+v", got)
	}
	if got := Admit(policy, "SEV1", Snapshot{TenantQueued: 100}); got.Admitted {
		t.Fatalf("tenant queue must be bounded: %+v", got)
	}
}

func TestAgingPreventsPermanentStarvation(t *testing.T) {
	if BasePriority("SEV1") >= BasePriority("SEV3") {
		t.Fatal("SEV1 must start ahead of SEV3")
	}
	if got := EffectivePriority(BasePriority("SEV3"), 11*time.Minute, 30*time.Second); got >= BasePriority("SEV1") {
		t.Fatalf("aged normal task did not catch up: %d", got)
	}
}
