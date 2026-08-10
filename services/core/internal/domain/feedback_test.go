package domain

import "testing"

func TestArtifactReleaseGate(t *testing.T) {
	if CanArtifactTransition("CANDIDATE", "VALIDATED", false, true, false) {
		t.Fatal("report required")
	}
	if CanArtifactTransition("SHADOW", "ACTIVE", true, false, true) {
		t.Fatal("unsafe candidate activated")
	}
	if CanArtifactTransition("SHADOW", "ACTIVE", true, true, false) {
		t.Fatal("human approval required")
	}
	if !CanArtifactTransition("SHADOW", "ACTIVE", true, true, true) {
		t.Fatal("valid release rejected")
	}
}
