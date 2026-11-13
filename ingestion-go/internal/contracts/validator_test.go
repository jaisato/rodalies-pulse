package contracts

import (
	"os"
	"path/filepath"
	"testing"
)

func resolveContractsDir(t *testing.T) string {
	t.Helper()
	candidates := []string{
		filepath.Join("..", "..", "..", "contracts"),
		"/contracts",
	}
	for _, c := range candidates {
		if st, err := os.Stat(c); err == nil && st.IsDir() {
			return c
		}
	}
	t.Fatalf("could not locate contracts directory in %v", candidates)
	return ""
}

func TestTripUpdatesContractValidAndViolations(t *testing.T) {
	spec, err := LoadContract(filepath.Join(resolveContractsDir(t), "trip_updates.yaml"))
	if err != nil {
		t.Fatalf("LoadContract failed: %v", err)
	}

	valid := map[string]any{
		"event_id":                "tu-1234567890ab",
		"entity_id":               "TUUPDATE_5115J28546R2",
		"trip_id":                 "5115J28546R2",
		"route_id":                "R2",
		"stop_id":                 "71801",
		"arrival_delay_seconds":   120,
		"departure_delay_seconds": 135,
		"schedule_relationship":   "SCHEDULED",
		"feed_timestamp":          "2026-11-13T15:00:00Z",
		"ingested_at":             "2026-11-13T15:00:05Z",
		"source_mode":             "replay",
	}
	if errs := spec.Validate(valid); len(errs) != 0 {
		t.Fatalf("expected 0 violations on valid record, got %v", errs)
	}

	invalid := map[string]any{
		"event_id":                "tu-bad",
		"entity_id":               "TUUPDATE_1015J23569C1",
		"trip_id":                 "1015J23569C1", // Madrid Núcleo 10 leak
		"route_id":                "C1",           // Not Rodalies R*
		"stop_id":                 "",             // Empty stop_id
		"arrival_delay_seconds":   -86400,         // Out of range
		"departure_delay_seconds": 0,
		"schedule_relationship":   "BOGUS",
		"feed_timestamp":          "not-a-timestamp",
		"ingested_at":             "2026-11-13T15:00:05Z",
		"source_mode":             "replay",
	}
	errs := spec.Validate(invalid)
	if len(errs) < 5 {
		t.Fatalf("expected >=5 contract violations on corrupt record, got %d: %v", len(errs), errs)
	}
}
