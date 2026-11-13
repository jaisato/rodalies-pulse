package gtfsrt

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestSanitizeWireStringHandlesLatin1AndTrailingSpaces(t *testing.T) {
	// "Plaça de Catalunya - Estació " encoded in ISO-8859-1 (ç=0xE7, ó=0xF3) + trailing space
	rawLatin1 := []byte{'P', 'l', 'a', 0xe7, 'a', ' ', 'd', 'e', ' ', 'C', 'a', 't', 'a', 'l', 'u', 'n', 'y', 'a', ' ', '-', ' ', 'E', 's', 't', 'a', 'c', 'i', 0xf3, ' '}
	got := SanitizeWireString(rawLatin1, true)
	want := "Plaça de Catalunya - Estació"
	if got != want {
		t.Fatalf("SanitizeWireString() = %q, want %q", got, want)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("expected valid UTF-8 output, got invalid bytes")
	}
}

func TestExtractRodaliesLine(t *testing.T) {
	cases := []struct {
		routeID string
		tripID  string
		want    string
	}{
		{"51T0001R1", "", "R1"},
		{"", "5115J28386R2S ", "R2S"},
		{"51T0003R2N", "5115J28000R2N", "R2N"},
		{"", "5115J78630R8", "R8"},
		{"51T0050R11", "", "R11"},
	}
	for _, tc := range cases {
		if got := ExtractRodaliesLine(tc.routeID, tc.tripID); got != tc.want {
			t.Errorf("ExtractRodaliesLine(%q, %q) = %q, want %q", tc.routeID, tc.tripID, got, tc.want)
		}
	}
}

func TestParseRealRenfeLiveTripUpdatesSnapshot(t *testing.T) {
	pbPath := filepath.Join("..", "..", "testdata", "renfe_live_trip_updates.pb")
	raw, err := os.ReadFile(pbPath)
	if err != nil {
		t.Fatalf("failed reading live Renfe fixture %s: %v", pbPath, err)
	}

	now := time.Date(2026, 11, 13, 15, 0, 0, 0, time.UTC)
	cataloniaUpdates, err := ParseTripUpdatesFeed(raw, "51", now)
	if err != nil {
		t.Fatalf("ParseTripUpdatesFeed failed on real Renfe .pb: %v", err)
	}
	if len(cataloniaUpdates) == 0 {
		t.Fatalf("expected Catalonia (Núcleo 51) updates in live Renfe snapshot, got 0")
	}

	for _, u := range cataloniaUpdates {
		if strings.HasSuffix(u.TripID, " ") {
			t.Fatalf("expected trailing space trimmed from trip_id, got %q", u.TripID)
		}
		if !strings.HasPrefix(u.TripID, "51") {
			t.Fatalf("expected Núcleo 51 filter to exclude non-Catalonia trip %q", u.TripID)
		}
		if !strings.HasPrefix(u.RouteID, "R") {
			t.Fatalf("expected extracted Rodalies route code starting with R, got %q (trip %q)", u.RouteID, u.TripID)
		}
		if u.StopID == "" {
			t.Fatalf("expected non-empty ADIF stop_id on %+v", u)
		}
	}
}

func TestParseRealRenfeLiveAlertsSnapshotTranscodesLatin1(t *testing.T) {
	pbPath := filepath.Join("..", "..", "testdata", "renfe_live_alerts.pb")
	raw, err := os.ReadFile(pbPath)
	if err != nil {
		t.Fatalf("failed reading live Renfe alerts fixture %s: %v", pbPath, err)
	}

	now := time.Date(2026, 11, 13, 15, 0, 0, 0, time.UTC)
	// Test both nationwide ("") to verify Latin-1 transcoding on Madrid/Catalonia alerts and "51" filter
	allAlerts, err := ParseAlertsFeed(raw, "", now)
	if err != nil {
		t.Fatalf("ParseAlertsFeed failed on real Renfe alerts .pb: %v", err)
	}
	if len(allAlerts) == 0 {
		t.Fatalf("expected >0 alerts in real Renfe snapshot")
	}
	for _, a := range allAlerts {
		if !utf8.ValidString(a.DescriptionText) {
			t.Fatalf("alert %s contains invalid UTF-8 after sanitization", a.AlertID)
		}
	}

	catAlerts, err := ParseAlertsFeed(raw, "51", now)
	if err != nil {
		t.Fatalf("ParseAlertsFeed(51) failed: %v", err)
	}
	if len(catAlerts) == 0 {
		t.Fatalf("expected >0 Rodalies de Catalunya (51T*) alerts in live snapshot")
	}
	for _, a := range catAlerts {
		if !strings.HasPrefix(a.RouteID, "R") {
			t.Fatalf("expected Rodalies route starting with R, got %q", a.RouteID)
		}
	}
}
