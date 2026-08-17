package domain

import (
	"encoding/json"
	"testing"
	"time"
)

func TestActionProposalHashAndExecutionKeyAreStable(t *testing.T) {
	proposal := ActionProposal{
		ProposalID: "incident:i-1:rollback:order-service:staging", Version: 1,
		ActionType: "rollback", Target: "order-service", Environment: "staging",
		Parameters: json.RawMessage(`{"target_version":"v41"}`), EvidenceIDs: []string{"ev-1"},
		ExpectedOutcome: "slo recovered", RiskLevel: "HIGH", Preconditions: []string{"incident open"},
		RollbackPlan: "reconcile", ExpiresAt: time.Date(2026, 8, 17, 1, 2, 3, 0, time.UTC),
	}
	proposal.ProposalHash = CalculateActionProposalHash(proposal)
	if proposal.ProposalHash != CalculateActionProposalHash(proposal) {
		t.Fatal("proposal hash is not deterministic")
	}
	if got := ActionExecutionIdempotencyKey(proposal); got != "proposal:5dd1445e14a4c28335a01dc6fb982883d55fe7a14f6feae57bb5af330ed4e47e" {
		t.Fatalf("unexpected idempotency key: %s", got)
	}
	proposal.Parameters = json.RawMessage(`{"target_version":"v40"}`)
	if proposal.ProposalHash == CalculateActionProposalHash(proposal) {
		t.Fatal("parameter tampering must change proposal hash")
	}
}
