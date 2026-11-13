package publisher

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/contracts"
	"github.com/segmentio/kafka-go"
)

type MessageSink interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type DLQEnvelope struct {
	DLQEventID    string         `json:"dlq_event_id"`
	ContractID    string         `json:"contract_id"`
	SourceTopic   string         `json:"source_topic"`
	Violations    []string       `json:"violations"`
	RawPayload    map[string]any `json:"raw_payload"`
	QuarantinedAt string         `json:"quarantined_at"`
}

type PublishStats struct {
	ValidPublished int
	DLQQuarantined int
}

type GovernedPublisher struct {
	sink        MessageSink
	serviceName string
}

func NewKafkaGovernedPublisher(brokers []string, serviceName string) *GovernedPublisher {
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Balancer:               &kafka.Hash{},
		AllowAutoTopicCreation: true,
		BatchTimeout:           20 * time.Millisecond,
		RequiredAcks:           kafka.RequireAll,
	}
	return &GovernedPublisher{
		sink:        writer,
		serviceName: serviceName,
	}
}

func NewGovernedPublisherWithSink(sink MessageSink, serviceName string) *GovernedPublisher {
	return &GovernedPublisher{sink: sink, serviceName: serviceName}
}

func (p *GovernedPublisher) Close() error {
	return p.sink.Close()
}

func (p *GovernedPublisher) PublishGovernedBatch(
	ctx context.Context,
	spec *contracts.ContractSpec,
	schemaID int,
	keyField string,
	records []map[string]any,
	now time.Time,
) (PublishStats, error) {
	var stats PublishStats
	var outMsgs []kafka.Message

	traceParent := newW3CTraceParent()

	for idx, rec := range records {
		violations := spec.Validate(rec)
		if len(violations) == 0 {
			payload, err := json.Marshal(rec)
			if err != nil {
				return stats, err
			}
			keyStr, _ := rec[keyField].(string)
			if keyStr == "" {
				keyStr = fmt.Sprintf("evt-%d", idx)
			}
			outMsgs = append(outMsgs, kafka.Message{
				Topic: spec.KafkaTopic,
				Key:   []byte(keyStr),
				Value: payload,
				Time:  now.UTC(),
				Headers: []kafka.Header{
					{Key: "traceparent", Value: []byte(traceParent)},
					{Key: "contract_id", Value: []byte(spec.ContractID)},
					{Key: "schema_id", Value: []byte(strconv.Itoa(schemaID))},
					{Key: "service_name", Value: []byte(p.serviceName)},
				},
			})
			stats.ValidPublished++
		} else {
			env := DLQEnvelope{
				DLQEventID:    fmt.Sprintf("dlq-%s-%d-%d", spec.ContractID, now.UnixNano(), idx),
				ContractID:    spec.ContractID,
				SourceTopic:   spec.KafkaTopic,
				Violations:    violations,
				RawPayload:    rec,
				QuarantinedAt: now.UTC().Format(time.RFC3339),
			}
			dlqBytes, err := json.Marshal(env)
			if err != nil {
				return stats, err
			}
			outMsgs = append(outMsgs, kafka.Message{
				Topic: spec.DLQTopic,
				Key:   []byte(env.DLQEventID),
				Value: dlqBytes,
				Time:  now.UTC(),
				Headers: []kafka.Header{
					{Key: "traceparent", Value: []byte(traceParent)},
					{Key: "contract_id", Value: []byte(spec.ContractID)},
					{Key: "dlq_reason", Value: []byte(violations[0])},
				},
			})
			stats.DLQQuarantined++
		}
	}

	if len(outMsgs) > 0 {
		if err := p.sink.WriteMessages(ctx, outMsgs...); err != nil {
			return stats, fmt.Errorf("write governed kafka batch: %w", err)
		}
	}
	return stats, nil
}

// newW3CTraceParent emits an OpenTelemetry W3C Trace Context header ready for Observatory correlation.
func newW3CTraceParent() string {
	var buf [24]byte
	_, _ = rand.Read(buf[:])
	traceID := hex.EncodeToString(buf[:16])
	spanID := hex.EncodeToString(buf[16:24])
	return fmt.Sprintf("00-%s-%s-01", traceID, spanID)
}
