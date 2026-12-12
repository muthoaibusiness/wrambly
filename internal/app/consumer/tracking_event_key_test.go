package jobs

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/warmbly/warmbly/internal/app/instancesettings"
	"github.com/warmbly/warmbly/internal/events"
)

func str(s string) *string { return &s }

func TestTrackingEventKeyPrefersAValidEventID(t *testing.T) {
	id := uuid.New()
	e := &events.TrackingEvent{EventType: events.EventTypeEmailOpened, TaskID: uuid.NewString(), Timestamp: "t", EventID: str(strings.ToUpper(id.String()))}
	if got := trackingEventKey(e); got != "ev:"+id.String() {
		t.Fatalf("key = %q, want the canonical lowercase id", got)
	}
	// Two different requests carry different ids, however alike they are otherwise.
	other := *e
	other.EventID = str(uuid.NewString())
	if trackingEventKey(e) == trackingEventKey(&other) {
		t.Fatal("distinct event ids produced one key")
	}
}

// An id that is not a UUID is never trusted as a key: it could be anything, and a
// repeated one would silently drop real events.
func TestTrackingEventKeyDoesNotTrustMalformedIDs(t *testing.T) {
	base := events.TrackingEvent{EventType: events.EventTypeEmailOpened, TaskID: uuid.NewString(), Timestamp: "2026-01-01T00:00:00.000000001Z", UserAgent: str("UA"), IPHash: str("h")}
	want := trackingEventKey(&base)
	if !strings.HasPrefix(want, "lg:") {
		t.Fatalf("event without an id keyed %q", want)
	}
	for _, bad := range []string{"", "   ", "not-a-uuid", uuid.Nil.String(), strings.Repeat("a", 4096)} {
		e := base
		e.EventID = str(bad)
		if got := trackingEventKey(&e); got != want {
			t.Errorf("event_id %q keyed %q, want the payload-derived %q", bad, got, want)
		}
	}
}

func TestLegacyTrackingEventKeyIsDeterministicAndSeparatesRequests(t *testing.T) {
	task := uuid.NewString()
	mk := func(mut func(*events.TrackingEvent)) string {
		e := events.TrackingEvent{EventType: events.EventTypeEmailClicked, TaskID: task, LinkID: str("l"), OriginalURL: str("https://example.test/"),
			Timestamp: "2026-01-01T00:00:00.000000001Z", UserAgent: str("UA"), IPHash: str("h")}
		if mut != nil {
			mut(&e)
		}
		return trackingEventKey(&e)
	}
	if mk(nil) != mk(nil) {
		t.Fatal("the same payload keyed differently on two reads")
	}
	for name, mut := range map[string]func(*events.TrackingEvent){
		"timestamp": func(e *events.TrackingEvent) { e.Timestamp = "2026-01-01T00:00:00.000000002Z" },
		"task":      func(e *events.TrackingEvent) { e.TaskID = uuid.NewString() },
		"type":      func(e *events.TrackingEvent) { e.EventType = events.EventTypeEmailOpened },
		"link":      func(e *events.TrackingEvent) { e.LinkID = str("m") },
		"source":    func(e *events.TrackingEvent) { e.IPHash = str("g") },
		"agent":     func(e *events.TrackingEvent) { e.UserAgent = str("UB") },
	} {
		if mk(mut) == mk(nil) {
			t.Errorf("changing the %s did not change the key", name)
		}
	}
	// Fields are separated, so moving a boundary between two of them is a different event.
	a := trackingEventKey(&events.TrackingEvent{TaskID: "ab", Timestamp: "c"})
	b := trackingEventKey(&events.TrackingEvent{TaskID: "a", Timestamp: "bc"})
	if a == b {
		t.Fatal("field boundaries are ambiguous")
	}
}

func TestWebhookEventIDIsStableAndScoped(t *testing.T) {
	if webhookEventID("click", "x") != webhookEventID("click", "x") {
		t.Fatal("not stable")
	}
	if webhookEventID("click", "x") == webhookEventID("open", "x") || webhookEventID("click", "x") == webhookEventID("click", "y") {
		t.Fatal("kind or identity did not change the id")
	}
	if webhookEventID("click", "x") == uuid.NewSHA1(uuid.Nil, []byte("click\x00x")) {
		t.Fatal("not namespaced")
	}
}

type fixedRetention int

func (f fixedRetention) RetentionWindows(context.Context) instancesettings.Retention {
	return instancesettings.Retention{EngagementEventDays: int(f)}
}

// A log row must outlive the replay horizon, whatever the operator sets.
func TestEngagementRetentionNeverUndercutsTheReplayHorizon(t *testing.T) {
	for in, want := range map[int]int{1: 8, 7: 8, 8: 8, 365: 365} {
		tc := &TrackingConsumer{retention: fixedRetention(in)}
		if got := tc.engagementRetentionDays(context.Background()); got != want {
			t.Errorf("retention %d resolved to %d, want %d", in, got, want)
		}
	}
}

// Keys are stored and compared across releases, so the derivation of a legacy key is frozen: an event retained
// by the bus or the dead-letter queue must derive the key it would have had on any other release.
func TestLegacyTrackingEventKeyIsFrozen(t *testing.T) {
	e := &events.TrackingEvent{
		EventType: events.EventTypeEmailClicked, TaskID: "11111111-2222-3333-4444-555555555555",
		LinkID: str("link"), OriginalURL: str("https://example.test/p"), Timestamp: "2026-09-12T07:00:00.000000001+00:00",
		IPHash: str("ip"), UserAgent: str("ua"),
	}
	const want = "lg:a16dfa9f3f6d99e153bb1d62be338ba6ee0284ec4027bb102a2eee3ee7036e97"
	if got := trackingEventKey(e); got != want {
		t.Fatalf("legacy key changed: %s", got)
	}
}
