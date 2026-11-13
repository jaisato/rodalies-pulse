package feeds

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/config"
)

func resolveReplayDir(t *testing.T) string {
	t.Helper()
	candidates := []string{
		filepath.Join("..", "..", "..", "data", "replay"),
		"/data/replay",
	}
	for _, c := range candidates {
		if st, err := os.Stat(c); err == nil && st.IsDir() {
			return c
		}
	}
	t.Fatalf("replay dir not found in %v", candidates)
	return ""
}

func TestCollectReplayTrimsTripIDAndLoadsAllStreams(t *testing.T) {
	cfg := config.Config{
		IngestionMode: "replay",
		ReplayDir:     resolveReplayDir(t),
	}
	poller := NewPoller(cfg)
	batch, err := poller.Collect(context.Background(), time.Date(2026, 11, 13, 16, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("Collect(replay) failed: %v", err)
	}
	if len(batch.TripUpdates) < 900 {
		t.Fatalf("expected >=900 replay trip updates, got %d", len(batch.TripUpdates))
	}
	if len(batch.Alerts) == 0 || len(batch.Weather) == 0 {
		t.Fatalf("expected non-empty alerts (%d) and weather (%d)", len(batch.Alerts), len(batch.Weather))
	}
	for _, rec := range batch.TripUpdates {
		if tid, ok := rec["trip_id"].(string); ok && strings.HasSuffix(tid, " ") {
			t.Fatalf("expected replay collector to trim trailing whitespace on trip_id %q", tid)
		}
	}
}

func TestCollectLiveFromMockHTTPServers(t *testing.T) {
	tuBytes, err := os.ReadFile(filepath.Join("..", "..", "testdata", "renfe_live_trip_updates.pb"))
	if err != nil {
		t.Fatal(err)
	}
	alBytes, err := os.ReadFile(filepath.Join("..", "..", "testdata", "renfe_live_alerts.pb"))
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/trip_updates.pb", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(tuBytes)
	})
	mux.HandleFunc("/alerts.pb", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(alBytes)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	cfg := config.Config{
		IngestionMode:       "live",
		NucleoFilter:        "51",
		RenfeTripUpdatesURL: srv.URL + "/trip_updates.pb",
		RenfeAlertsURL:      srv.URL + "/alerts.pb",
	}
	poller := NewPoller(cfg)
	batch, err := poller.Collect(context.Background(), time.Date(2026, 11, 13, 16, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("Collect(live) failed: %v", err)
	}
	if len(batch.TripUpdates) == 0 || len(batch.Alerts) == 0 {
		t.Fatalf("expected live Rodalies trip_updates (%d) and alerts (%d)", len(batch.TripUpdates), len(batch.Alerts))
	}
}

func TestFlotaJSONEndpointIsRejectedByConfig(t *testing.T) {
	t.Setenv("RENFE_TRIP_UPDATES_URL", "https://tiempo-real.renfe.com/data/flota.json")
	if _, err := config.FromEnv(); err == nil {
		t.Fatalf("expected compliance error when RENFE_TRIP_UPDATES_URL points to flota.json")
	}
}
