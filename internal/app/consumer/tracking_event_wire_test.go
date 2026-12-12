package jobs

import (
	"encoding/json"
	"testing"

	"github.com/iskorotkov/avro/v2"
	"github.com/warmbly/warmbly/internal/events"
	"github.com/warmbly/warmbly/internal/models"
)

// The tracking schema as the edge registers it (tracking/src/kafka.rs): event_id was added last, nullable with a null default.
const wireFields = `
	{"name": "event_type", "type": "string"},
	{"name": "task_id", "type": "string"},
	{"name": "original_url", "type": ["null", "string"], "default": null},
	{"name": "link_id", "type": ["null", "string"], "default": null},
	{"name": "timestamp", "type": "string"},
	{"name": "user_agent", "type": ["null", "string"], "default": null},
	{"name": "ip_hash", "type": ["null", "string"], "default": null},
	{"name": "client_ip", "type": ["null", "string"], "default": null},
	{"name": "scanner", "type": ["null", "string"], "default": null},
	{"name": "scanner_probable", "type": "boolean", "default": false}`

func wireSchema(t *testing.T, withID bool) avro.Schema {
	t.Helper()
	fields := wireFields
	if withID {
		fields += `, {"name": "event_id", "type": ["null", "string"], "default": null}`
	}
	s, err := avro.Parse(`{"type":"record","name":"TrackingEvent","namespace":"com.warmbly.tracking","fields":[` + fields + `]}`)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// previousTrackingEvent is the struct a consumer from before event_id decodes into.
type previousTrackingEvent struct {
	EventType       string  `avro:"event_type"`
	TaskID          string  `avro:"task_id"`
	OriginalURL     *string `avro:"original_url"`
	LinkID          *string `avro:"link_id"`
	Timestamp       string  `avro:"timestamp"`
	UserAgent       *string `avro:"user_agent"`
	IPHash          *string `avro:"ip_hash"`
	ClientIP        *string `avro:"client_ip"`
	Scanner         *string `avro:"scanner"`
	ScannerProbable bool    `avro:"scanner_probable"`
}

func TestTrackingEventWireCompatibilityAcrossTheEventIDRelease(t *testing.T) {
	id := "11111111-2222-4333-8444-555555555555"
	current := events.TrackingEvent{EventType: events.EventTypeEmailOpened, TaskID: "t", Timestamp: "x", EventID: &id}

	// New edge, new consumer.
	raw, err := models.EventAvro.Marshal(wireSchema(t, true), current)
	if err != nil {
		t.Fatal(err)
	}
	var got events.TrackingEvent
	if err := models.EventAvro.Unmarshal(wireSchema(t, true), raw, &got); err != nil || got.EventID == nil || *got.EventID != id {
		t.Fatalf("new to new: %+v, %v", got, err)
	}

	// New edge, consumer rolled back to the previous release: the extra field is skipped.
	var old previousTrackingEvent
	if err := models.EventAvro.Unmarshal(wireSchema(t, true), raw, &old); err != nil || old.TaskID != "t" {
		t.Fatalf("new edge to previous consumer: %+v, %v", old, err)
	}

	// Previous edge (or a retained message), new consumer: no id, and the consumer derives a key instead.
	raw, err = models.EventAvro.Marshal(wireSchema(t, false), previousTrackingEvent{EventType: events.EventTypeEmailOpened, TaskID: "t", Timestamp: "x"})
	if err != nil {
		t.Fatal(err)
	}
	got = events.TrackingEvent{}
	if err := models.EventAvro.Unmarshal(wireSchema(t, false), raw, &got); err != nil || got.EventID != nil {
		t.Fatalf("previous edge to new consumer: %+v, %v", got, err)
	}
	if k := trackingEventKey(&got); len(k) < 4 || k[:3] != "lg:" {
		t.Fatalf("legacy event keyed %q", k)
	}
}

func TestTrackingEventJSONCompatibilityAcrossTheEventIDRelease(t *testing.T) {
	var got events.TrackingEvent
	if err := json.Unmarshal([]byte(`{"event_type":"EMAIL_OPENED","task_id":"t","timestamp":"x"}`), &got); err != nil || got.EventID != nil {
		t.Fatalf("event without an id: %+v, %v", got, err)
	}
	if err := json.Unmarshal([]byte(`{"event_type":"EMAIL_OPENED","task_id":"t","timestamp":"x","event_id":"11111111-2222-4333-8444-555555555555"}`), &got); err != nil || got.EventID == nil {
		t.Fatalf("event with an id: %+v, %v", got, err)
	}
	// And the previous consumer's struct ignores the new key.
	var old previousTrackingEvent
	if err := json.Unmarshal([]byte(`{"event_type":"EMAIL_OPENED","task_id":"t","timestamp":"x","event_id":"11111111-2222-4333-8444-555555555555"}`), &old); err != nil {
		t.Fatal(err)
	}
}
