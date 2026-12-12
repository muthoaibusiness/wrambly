//go:build kafka

package eventbus

import (
	"errors"
	"strings"
	"testing"
	"time"

	ckf "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func header(h []ckf.Header, key string) string {
	for _, x := range h {
		if x.Key == key {
			return string(x.Value)
		}
	}
	return ""
}

func TestKafkaDeadLetterKeepsTheOriginalAndItsMetadata(t *testing.T) {
	topic := "warmbly.tracking-events"
	ts := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	msg := &ckf.Message{TopicPartition: ckf.TopicPartition{Topic: &topic, Partition: 3, Offset: 42}, Key: []byte("task-1"), Value: []byte{0, 0, 0, 0, 7, 1}, Timestamp: ts}
	dl, ok := buildKafkaDeadLetter(msg, "tracking-consumer", 6, errors.New(strings.Repeat("x", 1000)), ts.Add(time.Minute))
	if !ok || dl.Topic != topic+".dlq" || string(dl.Key) != "task-1" || string(dl.Value) != string(msg.Value) {
		t.Fatalf("original not preserved: %+v", dl)
	}
	for key, want := range map[string]string{
		hdrOriginTopic: topic, hdrOriginPartition: "3", hdrOriginOffset: "42", hdrOriginCons: "tracking-consumer",
		hdrAttempts: "6", hdrOriginTimestamp: "2026-12-12T09:00:00Z", hdrFailedAt: "2026-12-12T09:01:00Z",
	} {
		if got := header(dl.Headers, key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	if n := len([]rune(header(dl.Headers, hdrFailure))); n != dlqErrorRunes {
		t.Errorf("failure text %d runes, want it capped at %d", n, dlqErrorRunes)
	}
}

// The id follows the source position, so parking the same record twice is recognisably one record.
func TestKafkaDeadLetterIDIsStablePerRecord(t *testing.T) {
	topic := "t"
	at := func(off int64) *ckf.Message {
		return &ckf.Message{TopicPartition: ckf.TopicPartition{Topic: &topic, Partition: 1, Offset: ckf.Offset(off)}}
	}
	a, _ := buildKafkaDeadLetter(at(9), "g", 1, nil, time.Now())
	b, _ := buildKafkaDeadLetter(at(9), "g", 5, errors.New("later"), time.Now().Add(time.Hour))
	c, _ := buildKafkaDeadLetter(at(10), "g", 1, nil, time.Now())
	if header(a.Headers, hdrDLQID) != header(b.Headers, hdrDLQID) || header(a.Headers, hdrDLQID) == header(c.Headers, hdrDLQID) {
		t.Fatal("dead-letter id is not a function of group, topic, partition and offset")
	}
}

// A dead-letter topic's own records are never parked again, and a record with no topic cannot be.
func TestKafkaDeadLetterRefusesADeadLetterTopicAndAnEmptyRecord(t *testing.T) {
	dlq := "t.dlq"
	if _, ok := buildKafkaDeadLetter(&ckf.Message{TopicPartition: ckf.TopicPartition{Topic: &dlq}}, "g", 1, nil, time.Now()); ok {
		t.Fatal("parked a record already in a dead-letter topic")
	}
	if _, ok := buildKafkaDeadLetter(&ckf.Message{}, "g", 1, nil, time.Now()); ok {
		t.Fatal("parked a record with no topic")
	}
}
