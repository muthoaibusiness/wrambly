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

type fireRig struct {
	pool                *pgxpool.Pool
	repo                CampaignProgressRepository
	camp, contact, step uuid.UUID
	org                 uuid.UUID
}

func newFireRig(t *testing.T) *fireRig {
	t.Helper()
	dsn := disposablepg.New(t)
	if err := db.RunMigrations(dsn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	r := &fireRig{pool: pool, repo: NewCampaignProgressRepository(pool), camp: uuid.New(), contact: uuid.New(), step: uuid.New(), org: uuid.New()}
	// Foreign keys are not what is under test: a bare campaign and progress row stand in for the real ones.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SET session_replication_role = replica`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO campaigns (id, user_id, organization_id, name, description, days, updated_at, created_at) VALUES ($1, $2, $3, 'c', '', 1, now(), now())`, r.camp, uuid.New(), r.org); err != nil {
		t.Fatal(err)
	}
	r.addProgress(t, r.contact)
	return r
}

func (r *fireRig) addProgress(t *testing.T, contact uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SET session_replication_role = replica`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO campaign_contact_progress (campaign_id, contact_id, sequence_id) VALUES ($1, $2, $3)`, r.camp, contact, r.step); err != nil {
		t.Fatal(err)
	}
}

func (r *fireRig) state(t *testing.T, kind string) (state, stage, class string, run, failed int, org *uuid.UUID) {
	t.Helper()
	var st, sg, cl *string
	err := r.pool.QueryRow(context.Background(), `SELECT state, failed_stage, error_class, nodes_run, nodes_failed, organization_id FROM instant_fire_runs
		WHERE campaign_id=$1 AND contact_id=$2 AND sequence_id=$3 AND event_kind=$4`, r.camp, r.contact, r.step, kind).Scan(&st, &sg, &cl, &run, &failed, &org)
	if err != nil {
		t.Fatalf("no ledger row for %s: %v", kind, err)
	}
	deref := func(p *string) string {
		if p == nil {
			return ""
		}
		return *p
	}
	return deref(st), deref(sg), deref(cl), run, failed, org
}

// The claim and its ledger row are one statement: a claim is never without a row, and a lost claim writes none.
func TestInstantFireClaimWritesItsLedgerRowAtomically(t *testing.T) {
	r := newFireRig(t)
	ctx := context.Background()
	ok, err := r.repo.ClaimInstantFire(ctx, r.camp, r.contact, r.step, "click")
	if err != nil || !ok {
		t.Fatalf("first claim: %v %v", ok, err)
	}
	if st, _, _, _, _, org := r.state(t, "click"); st != "accepted" || org == nil || *org != r.org {
		t.Fatalf("ledger row %s org %v, want accepted for the campaign's organization", st, org)
	}
	if ok, err := r.repo.ClaimInstantFire(ctx, r.camp, r.contact, r.step, "click"); err != nil || ok {
		t.Fatalf("second claim of one kind won: %v %v", ok, err)
	}
	if ok, err := r.repo.ClaimInstantFire(ctx, r.camp, r.contact, uuid.New(), "click"); err != nil || ok {
		t.Fatalf("a claim with no progress row won: %v %v", ok, err)
	}
	var n int
	_ = r.pool.QueryRow(ctx, `SELECT count(*) FROM instant_fire_runs`).Scan(&n)
	if n != 1 {
		t.Fatalf("%d ledger rows, want 1", n)
	}
}

func TestInstantFireConcurrentClaimsHaveOneWinner(t *testing.T) {
	r := newFireRig(t)
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, err := r.repo.ClaimInstantFire(context.Background(), r.camp, r.contact, r.step, "open"); err == nil && ok {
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
}

func TestInstantFireStatesAcceptedRunningSucceededAndFailed(t *testing.T) {
	r := newFireRig(t)
	ctx := context.Background()
	for _, kind := range []string{"open", "reply"} {
		if ok, err := r.repo.ClaimInstantFire(ctx, r.camp, r.contact, r.step, kind); err != nil || !ok {
			t.Fatal(ok, err)
		}
		if err := r.repo.StartInstantFire(ctx, r.camp, r.contact, r.step, kind); err != nil {
			t.Fatal(err)
		}
		if st, _, _, _, _, _ := r.state(t, kind); st != "running" {
			t.Fatalf("%s: %s, want running", kind, st)
		}
	}
	_ = r.repo.FinishInstantFire(ctx, r.camp, r.contact, r.step, "open", InstantFireResult{NodesRun: 2})
	_ = r.repo.FinishInstantFire(ctx, r.camp, r.contact, r.step, "reply", InstantFireResult{Failed: true, Stage: "add_tag", Class: "timeout", NodesRun: 1, NodesFailed: 1})
	if st, _, _, run, _, _ := r.state(t, "open"); st != "succeeded" || run != 2 {
		t.Fatalf("open: %s %d", st, run)
	}
	if st, sg, cl, _, failed, _ := r.state(t, "reply"); st != "failed" || sg != "add_tag" || cl != "timeout" || failed != 1 {
		t.Fatalf("reply: %s %s %s %d", st, sg, cl, failed)
	}
}

// Crash recovery: only a fire older than the cutoff and still open is closed, once, and a late finish cannot reopen it.
func TestInstantFireReaperClosesOnlyStaleOpenFires(t *testing.T) {
	r := newFireRig(t)
	ctx := context.Background()
	for _, kind := range []string{"open", "click", "reply"} {
		if ok, err := r.repo.ClaimInstantFire(ctx, r.camp, r.contact, r.step, kind); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	_ = r.repo.StartInstantFire(ctx, r.camp, r.contact, r.step, "click")
	_ = r.repo.FinishInstantFire(ctx, r.camp, r.contact, r.step, "reply", InstantFireResult{})
	// open stays accepted, click stays running; both are made old. reply is closed and old.
	if _, err := r.pool.Exec(ctx, `UPDATE instant_fire_runs SET accepted_at = now() - interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	// a fresh fire of another contact must survive
	other := uuid.New()
	r.addProgress(t, other)
	if ok, err := r.repo.ClaimInstantFire(ctx, r.camp, other, r.step, "open"); err != nil || !ok {
		t.Fatal(ok, err)
	}

	closed, err := r.repo.FailStuckInstantFires(ctx, time.Now().Add(-15*time.Minute), 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(closed) != 2 {
		t.Fatalf("closed %d fires, want the 2 stale open ones: %+v", len(closed), closed)
	}
	for _, kind := range []string{"open", "click"} {
		if st, sg, cl, _, _, _ := r.state(t, kind); st != "failed" || sg != "interrupted" || cl != "lease_expired" {
			t.Fatalf("%s: %s %s %s", kind, st, sg, cl)
		}
	}
	if st, _, _, _, _, _ := r.state(t, "reply"); st != "succeeded" {
		t.Fatalf("a closed fire was touched: %s", st)
	}
	var fresh string
	if err := r.pool.QueryRow(ctx, `SELECT state FROM instant_fire_runs WHERE contact_id = $1`, other).Scan(&fresh); err != nil || fresh != "accepted" {
		t.Fatalf("a fire inside the lease was closed: %q %v", fresh, err)
	}
	// the original process finishing late does not reopen a closed fire
	_ = r.repo.FinishInstantFire(ctx, r.camp, r.contact, r.step, "open", InstantFireResult{})
	if st, _, _, _, _, _ := r.state(t, "open"); st != "failed" {
		t.Fatalf("a late finish rewrote a reaped fire: %s", st)
	}
	if again, _ := r.repo.FailStuckInstantFires(ctx, time.Now().Add(-15*time.Minute), 100); len(again) != 0 {
		t.Fatalf("a closed fire was closed twice: %+v", again)
	}
}

func TestInstantFireRetentionPrunesOnlyClosedRunsPastTheWindow(t *testing.T) {
	r := newFireRig(t)
	ctx := context.Background()
	for _, kind := range []string{"open", "click"} {
		if ok, err := r.repo.ClaimInstantFire(ctx, r.camp, r.contact, r.step, kind); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	_ = r.repo.FinishInstantFire(ctx, r.camp, r.contact, r.step, "open", InstantFireResult{})
	if _, err := r.pool.Exec(ctx, `UPDATE instant_fire_runs SET finished_at = now() - interval '90 days', accepted_at = now() - interval '90 days'`); err != nil {
		t.Fatal(err)
	}
	n, err := NewTableRetentionRepository(r.pool).PruneInstantFireRuns(ctx, time.Now().AddDate(0, 0, -30))
	if err != nil || n != 1 {
		t.Fatalf("pruned %d (%v), want the one closed run", n, err)
	}
	if st, _, _, _, _, _ := r.state(t, "click"); st != "accepted" {
		t.Fatalf("an open run was pruned or changed: %s", st)
	}
}
