package models

import (
	"testing"

	"github.com/google/uuid"
)

func TestStableWebhookEventID(t *testing.T) {
	org, other := uuid.New(), uuid.New()
	id := StableWebhookEventID(org, WebhookEventDeliverabilityBounce, "deliv:ndr:abc")
	if id != StableWebhookEventID(org, WebhookEventDeliverabilityBounce, "deliv:ndr:abc") {
		t.Fatal("the same occurrence got two ids")
	}
	for name, got := range map[string]uuid.UUID{
		"another key":          StableWebhookEventID(org, WebhookEventDeliverabilityBounce, "deliv:ndr:abd"),
		"another event type":   StableWebhookEventID(org, WebhookEventCampaignEmailBounced, "deliv:ndr:abc"),
		"another organization": StableWebhookEventID(other, WebhookEventDeliverabilityBounce, "deliv:ndr:abc"),
	} {
		if got == id {
			t.Errorf("%s produced the same id", name)
		}
	}
	// Pinned: an id derived under another namespace would not match what earlier deliveries carried.
	if got := StableWebhookEventID(uuid.Nil, "x", "y").String(); got != "6d76d74d-00aa-5ff5-9268-268994988511" {
		t.Fatalf("the derivation changed: %s", got)
	}
}
