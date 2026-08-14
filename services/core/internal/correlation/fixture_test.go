package correlation

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/relayops/relayops/services/core/internal/domain"
)

func TestPhaseZeroStormFixtureProducesExpectedGroupKeys(t *testing.T) {
	_, current, _, _ := runtime.Caller(0)
	path := filepath.Join(filepath.Dir(current), "..", "..", "..", "..", "benchmarks", "reports", "fixtures", "alert-storm-v1.jsonl")
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	policy := domain.CorrelationPolicy{StrategyVersion: "deterministic-v1", SelectedLabels: []string{"cluster", "namespace"}}
	keys := make(map[string]bool)
	eventIDs := make(map[string]bool)
	deliveries := 0
	var inventory []domain.AlertEnvelopeV1
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var event domain.AlertEnvelopeV1
		if err = json.Unmarshal(scanner.Bytes(), &event); err != nil {
			t.Fatal(err)
		}
		deliveries++
		eventIDs[event.EventID] = true
		keys[BuildGroupKey(event, policy).Hash] = true
		if event.Annotations["fixture_batch"] == "batch-0" && event.Service == "inventory" {
			inventory = append(inventory, event)
		}
	}
	if err = scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if deliveries != 230 || len(eventIDs) != 220 {
		t.Fatalf("deliveries=%d unique=%d", deliveries, len(eventIDs))
	}
	if len(keys) != 110 {
		t.Fatalf("group keys=%d want=110", len(keys))
	}
	if len(inventory) != 2 {
		t.Fatalf("inventory events=%d", len(inventory))
	}
	state := InitialState(inventory[0])
	changedAt := EffectiveAt(inventory[0])
	state, _, late := NextState(state, changedAt, inventory[1])
	if state != "RESOLVED" || !late {
		t.Fatalf("out-of-order state=%s late=%v", state, late)
	}
}
