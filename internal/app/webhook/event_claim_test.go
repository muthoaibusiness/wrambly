package webhook

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/warmbly/warmbly/internal/infrastructure/cache"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

// claimTable stands in for webhook_event_claims: a claim survives every service that shares it.
type claimTable struct {
	repository.WebhookRepository
	mu      sync.Mutex
	claimed map[uuid.UUID]bool
	err     error
}

func (r *claimTable) ClaimWebhookEvent(_ context.Context, _, id uuid.UUID) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return false, r.err
	}
	if r.claimed == nil {
		r.claimed = map[uuid.UUID]bool{}
	}
	if r.claimed[id] {
		return false, nil
	}
	r.claimed[id] = true
	return true, nil
}

func (r *claimTable) setErr(err error) {
	r.mu.Lock()
	r.err = err
	r.mu.Unlock()
}

func (*claimTable) MatchingEndpoints(context.Context, uuid.UUID, models.WebhookEventType) ([]models.WebhookEndpoint, error) {
	return nil, nil
}

type sinkCounts struct{ sink, record atomic.Int32 }

func newClaimingService(repo repository.WebhookRepository, c *cache.Cache) (*service, *sinkCounts) {
	s := &service{repo: repo, now: time.Now, cache: c}
	n := &sinkCounts{}
	s.WireDispatchSink(func(context.Context, uuid.UUID, models.WebhookEventType, any) { n.sink.Add(1) })
	s.WireRecordSink(func(context.Context, uuid.UUID, models.WebhookEventType, any) { n.record.Add(1) })
	return s, n
}

func dispatchDurable(s *service, id uuid.UUID) error {
	_, err := s.Dispatch(repository.WithEffectEventID(context.Background(), id), uuid.New(), models.WebhookEventCampaignEmailSent, nil)
	return err
}

func TestDuplicateDeliveryOfADurableEventReachesTheSinksOnce(t *testing.T) {
	s, n := newClaimingService(&claimTable{}, nil)
	id := uuid.New()
	for i := 0; i < 3; i++ {
		if err := dispatchDurable(s, id); err != nil {
			t.Fatal(err)
		}
	}
	if n.sink.Load() != 1 || n.record.Load() != 1 {
		t.Fatalf("sinks fired %d and %d times for one event, want once each", n.sink.Load(), n.record.Load())
	}
	if err := dispatchDurable(s, uuid.New()); err != nil || n.sink.Load() != 2 {
		t.Fatal("a different event was swallowed by the first one's claim")
	}
}

func TestConcurrentDeliveryOfADurableEventHasOneWinner(t *testing.T) {
	s, n := newClaimingService(&claimTable{}, nil)
	id := uuid.New()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = dispatchDurable(s, id)
		}()
	}
	close(start)
	wg.Wait()
	if n.sink.Load() != 1 {
		t.Fatalf("sink fired %d times under concurrent delivery, want 1", n.sink.Load())
	}
}

// A restarted consumer is a new service over the same table: it must not send the sinks an event the old one did.
func TestClaimSurvivesAConsumerRestart(t *testing.T) {
	table := &claimTable{}
	id := uuid.New()
	before, nb := newClaimingService(table, nil)
	_ = dispatchDurable(before, id)
	after, na := newClaimingService(table, nil)
	_ = dispatchDurable(after, id)
	if nb.sink.Load() != 1 || na.sink.Load() != 0 {
		t.Fatalf("sinks fired %d times before the restart and %d after, want 1 and 0", nb.sink.Load(), na.sink.Load())
	}
}

// With the database failing, nothing is sent to the sinks and the caller is told, so its retry is the one that delivers.
func TestClaimFailureIsReportedAndRecoveryDeliversOnce(t *testing.T) {
	table := &claimTable{err: errors.New("connection refused")}
	s, n := newClaimingService(table, nil)
	id := uuid.New()
	if err := dispatchDurable(s, id); err == nil {
		t.Fatal("a failed claim was not reported")
	}
	if n.sink.Load() != 0 || n.record.Load() != 0 {
		t.Fatal("the sinks fired without a claim")
	}
	table.setErr(nil)
	for i := 0; i < 2; i++ {
		if err := dispatchDurable(s, id); err != nil {
			t.Fatal(err)
		}
	}
	if n.sink.Load() != 1 {
		t.Fatalf("after recovery the sinks fired %d times, want 1", n.sink.Load())
	}
}

// Redis is only a compatibility copy for the previous release: it being down changes nothing.
func TestClaimDoesNotDependOnRedis(t *testing.T) {
	dead := &cache.Cache{Client: redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})}
	s, n := newClaimingService(&claimTable{}, dead)
	id := uuid.New()
	for i := 0; i < 3; i++ {
		if err := dispatchDurable(s, id); err != nil {
			t.Fatal(err)
		}
	}
	if n.sink.Load() != 1 {
		t.Fatalf("sink fired %d times with Redis down, want 1", n.sink.Load())
	}
}

// An event with no durable id is never claimed: each dispatch is its own occurrence.
func TestEventWithoutADurableIDIsNeverClaimed(t *testing.T) {
	table := &claimTable{err: errors.New("would fail if consulted")}
	s, n := newClaimingService(table, nil)
	for i := 0; i < 2; i++ {
		if _, err := s.Dispatch(context.Background(), uuid.New(), models.WebhookEventCampaignEmailSent, nil); err != nil {
			t.Fatal(err)
		}
	}
	if n.sink.Load() != 2 {
		t.Fatalf("sink fired %d times, want 2", n.sink.Load())
	}
}
