//go:build pgintegration

package repository

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/warmbly/warmbly/internal/infrastructure/db"
	"github.com/warmbly/warmbly/internal/testsupport/disposablepg"
)

func claimPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := disposablepg.New(t)
	if err := db.RunMigrations(dsn); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Sixteen processes claiming one event id: exactly one wins, and a fresh repository over the same database (a
// restarted process) still sees the claim.
func TestWebhookEventClaimHasOneWinnerAndSurvivesARestart(t *testing.T) {
	pool := claimPool(t)
	org, event := uuid.New(), uuid.New()
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, err := NewWebhookRepository(pool).ClaimWebhookEvent(context.Background(), org, event); err == nil && ok {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("%d winners, want 1", wins)
	}
	if ok, err := NewWebhookRepository(pool).ClaimWebhookEvent(context.Background(), org, event); err != nil || ok {
		t.Fatalf("a restarted process re-won the claim: %v %v", ok, err)
	}
}

// A claim made inside a transaction that rolls back is not lost: the sinks may already have run.
func TestWebhookEventClaimIsNotPartOfTheCallersTransaction(t *testing.T) {
	pool := claimPool(t)
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	org, event := uuid.New(), uuid.New()
	if ok, err := NewWebhookRepository(pool).ClaimWebhookEvent(ctx, org, event); err != nil || !ok {
		t.Fatal(ok, err)
	}
	_ = tx.Rollback(ctx)
	if ok, _ := NewWebhookRepository(pool).ClaimWebhookEvent(ctx, org, event); ok {
		t.Fatal("the claim vanished")
	}
}

func TestWebhookEventClaimRetentionPrunesOnlyOldClaims(t *testing.T) {
	pool := claimPool(t)
	ctx := context.Background()
	repo := NewWebhookRepository(pool)
	oldID, freshID := uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{oldID, freshID} {
		if ok, err := repo.ClaimWebhookEvent(ctx, uuid.New(), id); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	if _, err := pool.Exec(ctx, `UPDATE webhook_event_claims SET claimed_at = now() - interval '60 days' WHERE event_id = $1`, oldID); err != nil {
		t.Fatal(err)
	}
	n, err := NewTableRetentionRepository(pool).PruneWebhookEventClaims(ctx, time.Now().AddDate(0, 0, -30))
	if err != nil || n != 1 {
		t.Fatalf("pruned %d (%v), want 1", n, err)
	}
	if ok, _ := repo.ClaimWebhookEvent(ctx, uuid.New(), freshID); ok {
		t.Fatal("a fresh claim was pruned")
	}
}
