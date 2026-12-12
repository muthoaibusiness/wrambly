package advanced

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

// idDispatcher records the durable id each dispatch carried.
type idDispatcher struct {
	mu  sync.Mutex
	ids map[models.WebhookEventType][]uuid.UUID
}

func (d *idDispatcher) Dispatch(ctx context.Context, _ uuid.UUID, t models.WebhookEventType, _ any) (uuid.UUID, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ids == nil {
		d.ids = map[models.WebhookEventType][]uuid.UUID{}
	}
	id := repository.SendResultEffectEventID(ctx)
	d.ids[t] = append(d.ids[t], id)
	return id, nil
}

// The same NDR synced twice is recorded once by the store and must reach webhook endpoints and sinks once: every
// delivery carries the same event id, and each event type its own.
func TestRedeliveredNDRKeepsItsWebhookEventIDs(t *testing.T) {
	org := uuid.New()
	f := newReportFixture(org, org)
	d := &idDispatcher{}
	f.svc.dispatcher = d
	for _, id := range []string{"camp-1@sender.test", "camp-1@sender.test", "camp-2@sender.test"} {
		if err := f.svc.RecordInboundBounce(context.Background(), f.sender, id, "lead@prospect.test", "550 no such user"); err != nil {
			t.Fatal(err)
		}
	}
	for _, typ := range []models.WebhookEventType{models.WebhookEventCampaignEmailBounced, models.WebhookEventDeliverabilityBounce} {
		got := d.ids[typ]
		if len(got) != 3 || got[0] == uuid.Nil || got[0] != got[1] || got[0] == got[2] {
			t.Fatalf("%s ids %v: want the first two equal, the third different, none nil", typ, got)
		}
	}
	if d.ids[models.WebhookEventCampaignEmailBounced][0] == d.ids[models.WebhookEventDeliverabilityBounce][0] {
		t.Fatal("two event types of one NDR share an id")
	}
}

// An event with no natural key keeps a fresh id, and an id the caller already set is never replaced.
func TestEmitOnceKeyHandling(t *testing.T) {
	org := uuid.New()
	d := &idDispatcher{}
	s := &service{dispatcher: d}
	s.emitOnce(context.Background(), org, models.WebhookEventCustom, nil, "")
	if d.ids[models.WebhookEventCustom][0] != uuid.Nil {
		t.Fatal("a keyless event was given a stable id")
	}
	preset := uuid.New()
	s.emitOnce(repository.WithEffectEventID(context.Background(), preset), org, models.WebhookEventCustom, nil, "k")
	if d.ids[models.WebhookEventCustom][1] != preset {
		t.Fatal("an id already on the context was replaced")
	}
}

func TestReplyEventKey(t *testing.T) {
	a := uuid.New()
	if replyEventKey(a, "<m1@x>") != replyEventKey(a, " m1@x ") {
		t.Fatal("angle brackets and spaces changed the key")
	}
	if replyEventKey(a, "m1@x") == replyEventKey(uuid.New(), "m1@x") {
		t.Fatal("two mailboxes share a reply key")
	}
	if replyEventKey(a, "") != "" {
		t.Fatal("a reply with no Message-ID got a key")
	}
}
