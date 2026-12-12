package webhook

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/warmbly/warmbly/internal/infrastructure/cache"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

type noEndpoints struct{ repository.WebhookRepository }

func (noEndpoints) MatchingEndpoints(context.Context, uuid.UUID, models.WebhookEventType) ([]models.WebhookEndpoint, error) {
	return nil, nil
}

// With the claim store unreachable, a repeat of a durable event reaches the sinks again: duplicates are possible,
// a lost event is not. A repeat is a duplicate only; every first dispatch still reaches them.
func TestDispatchFailsOpenWhenTheClaimStoreIsDown(t *testing.T) {
	dead := &cache.Cache{Client: redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})}
	s := &service{repo: noEndpoints{}, now: time.Now, cache: dead}
	var sink, rec int
	s.WireDispatchSink(func(context.Context, uuid.UUID, models.WebhookEventType, any) { sink++ })
	s.WireRecordSink(func(context.Context, uuid.UUID, models.WebhookEventType, any) { rec++ })

	ctx := repository.WithEffectEventID(context.Background(), uuid.New())
	for i := 0; i < 3; i++ {
		if _, err := s.Dispatch(ctx, uuid.New(), models.WebhookEventCampaignEmailSent, nil); err != nil {
			t.Fatal(err)
		}
	}
	if sink != 3 || rec != 3 {
		t.Fatalf("sinks fired %d and %d times over 3 dispatches with the store down, want 3 each", sink, rec)
	}
}

// Without a cache wired (a deployment with no Redis) the same holds, and an event with no durable id is never claimed.
func TestDispatchWithoutACacheOrAnIDNeverSkipsSinks(t *testing.T) {
	s := &service{repo: noEndpoints{}, now: time.Now}
	var sink int
	s.WireDispatchSink(func(context.Context, uuid.UUID, models.WebhookEventType, any) { sink++ })
	for i := 0; i < 2; i++ {
		_, _ = s.Dispatch(repository.WithEffectEventID(context.Background(), uuid.New()), uuid.New(), models.WebhookEventCampaignEmailSent, nil)
		_, _ = s.Dispatch(context.Background(), uuid.New(), models.WebhookEventCampaignEmailSent, nil)
	}
	if sink != 4 {
		t.Fatalf("sink fired %d times, want 4", sink)
	}
}
