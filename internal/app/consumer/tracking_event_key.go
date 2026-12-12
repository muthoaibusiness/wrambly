package jobs

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/google/uuid"
	"github.com/warmbly/warmbly/internal/events"
)

// webhookNamespace scopes the webhook event ids derived from tracking events,
// so they cannot equal an id minted for anything else.
var webhookNamespace = uuid.MustParse("5d8e6a52-7c1f-4f0e-9a58-0b6a1f0c7d31")

// trackingEventKey is the identity under which an open or click is written once.
//
//   - An event carrying a valid UUID event_id is keyed on it ("ev:<uuid>"),
//     whatever else it says. Anything else in that field is not trusted.
//   - An event from an edge that predates event_id, still on the bus during an
//     upgrade or retained by the dead-letter queue, is keyed on its own bytes
//     ("lg:<sha256>"): the same payload always yields the same key, and two
//     requests differ in at least their nanosecond timestamp.
//
// The key is only ever compared together with the task id (the unique indexes
// are on (task_id, event_key)), so a repeated or forged id can drop nothing
// outside its own task.
func trackingEventKey(e *events.TrackingEvent) string {
	if e.EventID != nil {
		if id, err := uuid.Parse(strings.TrimSpace(*e.EventID)); err == nil && id != uuid.Nil {
			return "ev:" + id.String()
		}
	}
	h := sha256.New()
	for _, part := range []string{e.EventType, e.TaskID, deref(e.LinkID), deref(e.OriginalURL), e.Timestamp, deref(e.IPHash), deref(e.UserAgent)} {
		h.Write([]byte(part))
		h.Write([]byte{0})
	}
	return "lg:" + hex.EncodeToString(h.Sum(nil))
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// webhookEventID is the stable id of the webhook an engagement produces: the same
// engagement, however many times it is processed, is one event to the customer.
func webhookEventID(kind, identity string) uuid.UUID {
	return uuid.NewSHA1(webhookNamespace, []byte(kind+"\x00"+identity))
}
