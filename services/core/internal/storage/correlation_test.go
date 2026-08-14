package storage

import "testing"

func TestStrongerSeverity(t *testing.T) {
	if got := strongerSeverity("SEV3", "SEV1"); got != "SEV1" {
		t.Fatalf("got %s", got)
	}
	if got := strongerSeverity("SEV2", "SEV4"); got != "SEV2" {
		t.Fatalf("got %s", got)
	}
}

func TestPrefixedAlertGroupColumns(t *testing.T) {
	value := prefixedAlertGroupColumns("g")
	if value == "" || value[:5] != "g.id," {
		t.Fatalf("unexpected columns %q", value)
	}
}
