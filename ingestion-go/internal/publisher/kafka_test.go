package publisher

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/contracts"
	"github.com/segmentio/kafka-go"
)

type memorySink struct {
	messages []kafka.Message
}

func (m *memorySink) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	m.messages = append(m.messages, msgs...)
	return nil
}

func (m *memorySink) Close() error { return nil }

func findContract(t *testing.T) string {
	t.Helper()
	for _, p := range []string{filepath.Join("..", "..", "..", "contracts", "trip_updates.yaml"), "/contracts/trip_updates.yaml"} {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	t.Fatal("trip_updates.yaml not found")
	return ""
}

func TestPublishGovernedBatchRoutesValidAndDLQWithOTelHeaders(t *testing.T) {
	spec, err := contracts.LoadContract(findContract(t))
	if err != nil {
		t.Fatal(err)
	}
	sink := &memorySink{}
	pub := NewGovernedPublisherWithSink(sink, "rodalies-test")

	records := []map[string]any{
		{
			"event_id":                "tu-good0001",
			"entity_id":               "TUUPDATE_5115J25676R1",
			"trip_id":                 "5115J25676R1",
			"route_id":                "R1",
			"stop_id":                 "79100",
			"arrival_delay_seconds":   320,
			"departure_delay_seconds": 330,
			"schedule_relationship":   "SCHEDULED",
			"feed_timestamp":          "2026-11-13T15:00:00Z",
			"ingested_at":             "2026-11-13T15:00:04Z",
			"source_mode":             "replay",
		},
		{
			"event_id":                "tu-corrupt99",
			"entity_id":               "TUUPDATE_CORRUPT",
			"trip_id":                 "5115J99999R1",
			"route_id":                "R1",
			"stop_id":                 "", // violates required stop_id
			"arrival_delay_seconds":   100,
			"departure_delay_seconds": 100,
			"schedule_relationship":   "SCHEDULED",
			"feed_timestamp":          "2026-11-13T15:00:00Z",
			"ingested_at":             "2026-11-13T15:00:04Z",
			"source_mode":             "replay",
		},
	}

	stats, err := pub.PublishGovernedBatch(context.Background(), spec, 7, "trip_id", records, time.Now())
	if err != nil {
		t.Fatalf("PublishGovernedBatch failed: %v", err)
	}
	if stats.ValidPublished != 1 || stats.DLQQuarantined != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if len(sink.messages) != 2 {
		t.Fatalf("expected 2 kafka messages, got %d", len(sink.messages))
	}
	if sink.messages[0].Topic != "rodalies.raw.trip_updates" {
		t.Errorf("unexpected valid topic %s", sink.messages[0].Topic)
	}
	if sink.messages[1].Topic != "rodalies.dlq.events" {
		t.Errorf("unexpected DLQ topic %s", sink.messages[1].Topic)
	}

	var env DLQEnvelope
	if err := json.Unmarshal(sink.messages[1].Value, &env); err != nil {
		t.Fatal(err)
	}
	if env.ContractID != "rodalies.trip_updates.v1" || len(env.Violations) == 0 {
		t.Fatalf("unexpected DLQ envelope: %+v", env)
	}

	foundTrace := false
	for _, h := range sink.messages[0].Headers {
		if h.Key == "traceparent" && strings.HasPrefix(string(h.Value), "00-") {
			foundTrace = true
		}
	}
	if !foundTrace {
		t.Fatalf("expected W3C OpenTelemetry traceparent header on published Kafka message")
	}
}
