//go:build pgintegration

package webhook

import (
	"context"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/warmbly/warmbly/internal/infrastructure/cache"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

func disposableCache(t *testing.T) *cache.Cache {
	t.Helper()
	raw := os.Getenv("P61_DISPOSABLE_REDIS")
	if raw == "" {
		t.Skip("P61_DISPOSABLE_REDIS not set")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") || u.Port() == "6379" || u.Port() == "16379" {
		t.Fatal("refusing a redis that is not a disposable loopback one")
	}
	c, err := cache.New(raw)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// The claim's guarantees and limits against a real Redis: exactly one winner among concurrent dispatches, a
// claim that is lost means the sinks fire again (duplicate), and a claim whose owner died before the sinks ran
// means they never do for that event (loss, until the claim expires).
func TestEventClaimSemanticsOnRealRedis(t *testing.T) {
	rdb := disposableCache(t)
	newSvc := func(fired *atomic.Int32) *service {
		s := &service{repo: noEndpoints{}, now: time.Now, cache: rdb}
		s.WireDispatchSink(func(context.Context, uuid.UUID, models.WebhookEventType, any) { fired.Add(1) })
		return s
	}
	run := func(s *service, id uuid.UUID, n int) {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, _ = s.Dispatch(repository.WithEffectEventID(context.Background(), id), uuid.New(), models.WebhookEventCampaignEmailOpened, nil)
			}()
		}
		close(start)
		wg.Wait()
	}

	t.Run("concurrent dispatches have one winner", func(t *testing.T) {
		var fired atomic.Int32
		run(newSvc(&fired), uuid.New(), 64)
		if fired.Load() != 1 {
			t.Fatalf("sink fired %d times, want 1", fired.Load())
		}
	})
	t.Run("a lost claim lets a replay fire the sink again", func(t *testing.T) {
		var fired atomic.Int32
		s, id := newSvc(&fired), uuid.New()
		run(s, id, 1)
		if err := rdb.Del(context.Background(), "wh:evt:"+id.String()).Err(); err != nil { // eviction, restart or failover
			t.Fatal(err)
		}
		run(s, id, 1)
		if fired.Load() != 2 {
			t.Fatalf("sink fired %d times, want 2 (a duplicate after the claim was lost)", fired.Load())
		}
	})
	t.Run("a claim whose owner died first suppresses the sink", func(t *testing.T) {
		var fired atomic.Int32
		s, id := newSvc(&fired), uuid.New()
		if err := rdb.Set(context.Background(), "wh:evt:"+id.String(), 1, eventClaimTTL).Err(); err != nil { // claimed, then the process died
			t.Fatal(err)
		}
		run(s, id, 1)
		if fired.Load() != 0 {
			t.Fatalf("sink fired %d times, want 0 (the effect is lost until the claim expires)", fired.Load())
		}
	})
}
