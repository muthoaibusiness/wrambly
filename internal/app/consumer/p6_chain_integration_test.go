//go:build pgintegration

package jobs

import (
	"context"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/warmbly/warmbly/internal/app/advanced"
	"github.com/warmbly/warmbly/internal/app/webhook"
	"github.com/warmbly/warmbly/internal/events"
	"github.com/warmbly/warmbly/internal/infrastructure/cache"
	"github.com/warmbly/warmbly/internal/infrastructure/codec"
	"github.com/warmbly/warmbly/internal/infrastructure/db"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
	"github.com/warmbly/warmbly/internal/testsupport/disposablepg"
)

type chain struct {
	pool                *pgxpool.Pool
	tc                  *TrackingConsumer
	progress            repository.CampaignProgressRepository
	task                uuid.UUID
	camp, contact, seq  uuid.UUID
	sinkCalls, recCalls atomic.Int32
}

func disposableRedis(t *testing.T) *cache.Cache {
	t.Helper()
	raw := os.Getenv("P61_DISPOSABLE_REDIS")
	if raw == "" {
		t.Skip("P61_DISPOSABLE_REDIS not set")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost") || u.Port() == "6379" || u.Port() == "16379" {
		t.Fatalf("refusing a redis that is not a disposable loopback one")
	}
	c, err := cache.New(raw)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// newChain builds the production objects (repositories, advanced service, webhook service) over an empty database
// and a throwaway redis, with two verified webhook endpoints and one synthetic campaign step.
func newChain(t *testing.T) *chain {
	t.Helper()
	ctx := context.Background()
	dsn := disposablepg.New(t)
	if err := db.RunMigrations(dsn); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	database, err := db.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(database.Close)

	c := &chain{pool: pool, task: uuid.New(), camp: uuid.New(), contact: uuid.New(), seq: uuid.New()}
	user, org, mailbox := uuid.New(), uuid.New(), uuid.New()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO users(id, first_name, last_name, email) VALUES ($1,'A','B',$2)`, []any{user, user.String() + "@p61.test"}},
		{`INSERT INTO organizations(id, name, owner_user_id, slug) VALUES ($1,'p61',$2,$3)`, []any{org, user, org.String()}},
		{`INSERT INTO campaigns(id, user_id, organization_id, name, description, days, updated_at, created_at) VALUES ($1,$2,$3,'c','',127,now(),now())`, []any{c.camp, user, org}},
		{`INSERT INTO contacts(id, user_id, organization_id, first_name, last_name, email, company, phone, custom_fields) VALUES ($1,$2,$3,'x','y','lead@p61.test','','','{}')`, []any{c.contact, user, org}},
		{`INSERT INTO sequences(id, campaign_id, organization_id, name, subject, body_plain, body_html) VALUES ($1,$2,$3,'s','s','','')`, []any{c.seq, c.camp, org}},
		{`INSERT INTO campaign_contact_progress(campaign_id, contact_id, sequence_id) VALUES ($1,$2,$3)`, []any{c.camp, c.contact, c.seq}},
		{`INSERT INTO email_accounts(id, user_id, organization_id, email, name, signature_plain, signature_html, provider, warmup_tag) VALUES ($1,$2,$3,$4,'m','','','smtp_imap','')`, []any{mailbox, user, org, "m@p61.test"}},
		{`INSERT INTO tasks(id, task_type, email_account_id, message_id) VALUES ($1,'campaign',$2,$3)`, []any{c.task, mailbox, "<" + c.task.String() + "@p61.test>"}},
		{`INSERT INTO campaign_tasks(task_id, campaign_id, contact_id, sequence_id) VALUES ($1,$2,$3,$4)`, []any{c.task, c.camp, c.contact, c.seq}},
	} {
		if _, err := pool.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	for i := 0; i < 2; i++ {
		if _, err := pool.Exec(ctx, `INSERT INTO webhook_endpoints(id, organization_id, url, secret, event_types, enabled, verified_at)
			VALUES ($1,$2,$3,'s',ARRAY['campaign.email_opened','campaign.email_clicked'],true,now())`, uuid.New(), org, "https://example.test/hook"+string(rune('a'+i))); err != nil {
			t.Fatalf("seed endpoint: %v", err)
		}
	}

	rdb := disposableRedis(t)
	wh := webhook.NewService(repository.NewWebhookRepository(pool))
	wh.WireThrottle(rdb, webhook.StaticLimit(1_000_000))
	wh.WireDispatchSink(func(context.Context, uuid.UUID, models.WebhookEventType, any) { c.sinkCalls.Add(1) })
	wh.WireRecordSink(func(context.Context, uuid.UUID, models.WebhookEventType, any) { c.recCalls.Add(1) })

	c.progress = repository.NewCampaignProgressRepository(pool)
	camps, contacts := repository.NewCampaignRepostory(database), repository.NewContactRepostory(database)
	adv := advanced.NewService(repository.NewAdvancedOutreachRepository(pool), camps, nil, nil, contacts, c.progress, nil, nil, nil, nil, nil)
	adv.WireDispatcher(wh)

	c.tc, err = NewTrackingConsumer(nil, codec.NewJSON(), events.TopicTrackingEvents, "p61", repository.NewTaskRepository(pool), c.progress, camps, contacts, nil,
		repository.NewTrackingDedupeRepository(pool), nil, repository.NewLinkClickRepository(pool), adv, nil, repository.NewEmailOpenRepository(pool), nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *chain) event(kind, id string) *events.TrackingEvent {
	ua, ip := "Mozilla/5.0 Thunderbird", "h"
	e := &events.TrackingEvent{EventType: kind, TaskID: c.task.String(), Timestamp: time.Now().UTC().Format(time.RFC3339Nano), UserAgent: &ua, IPHash: &ip}
	if id != "" {
		e.EventID = &id
	}
	if kind == events.EventTypeEmailClicked {
		u, l := "https://example.test/p", uuid.NewString()
		e.OriginalURL, e.LinkID = &u, &l
	}
	return e
}

func (c *chain) handleConcurrently(t *testing.T, e *events.TrackingEvent, n int) {
	t.Helper()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ev := *e
			if err := c.tc.HandleTrackingEvent(context.Background(), &ev); err != nil {
				t.Errorf("HandleTrackingEvent: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
}

func (c *chain) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := c.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// forgetProcessed is what a crash between the effects and the processed mark looks like to the next delivery.
func (c *chain) forgetProcessed(t *testing.T) {
	t.Helper()
	if _, err := c.pool.Exec(context.Background(), `DELETE FROM tracking_events_processed WHERE task_id = $1`, c.task); err != nil {
		t.Fatal(err)
	}
}

func (c *chain) assertOneWebhookEvent(t *testing.T, eventType string) {
	t.Helper()
	// A person's click is announced once the burst window has passed, so give it that long, then let any duplicate land.
	for deadline := time.Now().Add(20 * time.Second); c.count(t, `SELECT count(*) FROM webhook_deliveries WHERE event_type = $1`, eventType) == 0 && time.Now().Before(deadline); {
		time.Sleep(200 * time.Millisecond)
	}
	time.Sleep(1500 * time.Millisecond)
	rows := c.count(t, `SELECT count(*) FROM webhook_deliveries WHERE event_type = $1`, eventType)
	ids := c.count(t, `SELECT count(DISTINCT event_id) FROM webhook_deliveries WHERE event_type = $1`, eventType)
	if rows != 2 || ids != 1 {
		t.Fatalf("%s: %d deliveries over %d event ids, want 2 endpoints and 1 id", eventType, rows, ids)
	}
}

func TestChainConcurrentOpenOnRealPostgres(t *testing.T) {
	c := newChain(t)
	c.handleConcurrently(t, c.event(events.EventTypeEmailOpened, uuid.NewString()), 32)
	if n := c.count(t, `SELECT count(*) FROM email_opens WHERE task_id = $1`, c.task); n != 1 {
		t.Fatalf("%d open rows, want 1", n)
	}
	c.assertOneWebhookEvent(t, "campaign.email_opened")
	if c.sinkCalls.Load() != 1 || c.recCalls.Load() != 1 {
		t.Fatalf("integration sinks fired %d and %d times for one event, want once each", c.sinkCalls.Load(), c.recCalls.Load())
	}
}

func TestChainConcurrentClickOnRealPostgres(t *testing.T) {
	c := newChain(t)
	c.handleConcurrently(t, c.event(events.EventTypeEmailClicked, uuid.NewString()), 32)
	if n := c.count(t, `SELECT count(*) FROM email_link_clicks WHERE task_id = $1`, c.task); n != 1 {
		t.Fatalf("%d click rows, want 1", n)
	}
	c.assertOneWebhookEvent(t, "campaign.email_clicked")
	if c.sinkCalls.Load() != 1 || c.recCalls.Load() != 1 {
		t.Fatalf("integration sinks fired %d and %d times for one click, want once each", c.sinkCalls.Load(), c.recCalls.Load())
	}
}

// A replay, or a redelivery after a crash, finds nothing marked and runs the whole handler again.
func TestChainReplayAfterALostMarkOnRealPostgres(t *testing.T) {
	for _, kind := range []string{events.EventTypeEmailOpened, events.EventTypeEmailClicked} {
		t.Run(kind, func(t *testing.T) {
			c := newChain(t)
			e := c.event(kind, uuid.NewString())
			for i := 0; i < 3; i++ {
				c.handleConcurrently(t, e, 1)
				c.forgetProcessed(t)
			}
			table, hook := "email_opens", "campaign.email_opened"
			if kind == events.EventTypeEmailClicked {
				table, hook = "email_link_clicks", "campaign.email_clicked"
			}
			if n := c.count(t, `SELECT count(*) FROM `+table+` WHERE task_id = $1`, c.task); n != 1 {
				t.Fatalf("%d rows in %s after three runs, want 1", n, table)
			}
			c.assertOneWebhookEvent(t, hook)
			if c.sinkCalls.Load() != 1 || c.recCalls.Load() != 1 {
				t.Fatalf("sinks fired %d and %d times across three runs", c.sinkCalls.Load(), c.recCalls.Load())
			}
		})
	}
}

// An event from an edge that predates event_id keys on its own fields and is written once.
func TestChainLegacyEventOnRealPostgres(t *testing.T) {
	c := newChain(t)
	e := c.event(events.EventTypeEmailOpened, "")
	for i := 0; i < 3; i++ {
		c.handleConcurrently(t, e, 4)
		c.forgetProcessed(t)
	}
	if n := c.count(t, `SELECT count(*) FROM email_opens WHERE task_id = $1`, c.task); n != 1 {
		t.Fatalf("%d open rows for one legacy event, want 1", n)
	}
	c.assertOneWebhookEvent(t, "campaign.email_opened")
}

// Two real opens are two events: they carry two ids.
func TestChainSeparateOpensStaySeparateOnRealPostgres(t *testing.T) {
	c := newChain(t)
	c.handleConcurrently(t, c.event(events.EventTypeEmailOpened, uuid.NewString()), 1)
	c.handleConcurrently(t, c.event(events.EventTypeEmailOpened, uuid.NewString()), 1)
	if n := c.count(t, `SELECT count(*) FROM email_opens WHERE task_id = $1`, c.task); n != 2 {
		t.Fatalf("%d open rows, want 2", n)
	}
}

// A missing or invalid unique index must cost de-duplication, never the write.
func TestChainWithoutTheIndexStillLogsOnRealPostgres(t *testing.T) {
	c := newChain(t)
	if _, err := c.pool.Exec(context.Background(), `DROP INDEX idx_email_opens_event_key`); err != nil {
		t.Fatal(err)
	}
	e := c.event(events.EventTypeEmailOpened, uuid.NewString())
	for i := 0; i < 2; i++ {
		c.handleConcurrently(t, e, 1)
		c.forgetProcessed(t)
	}
	if n := c.count(t, `SELECT count(*) FROM email_opens WHERE task_id = $1`, c.task); n != 2 {
		t.Fatalf("%d open rows without the index, want 2 (logging continues, de-duplication is lost)", n)
	}
}

// The instant-action claim is one compare-and-set in SQL.
func TestChainInstantFireClaimIsExclusiveOnRealPostgres(t *testing.T) {
	c := newChain(t)
	var won atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, err := c.progress.ClaimInstantFire(context.Background(), c.camp, c.contact, c.seq, "open"); err != nil {
				t.Error(err)
			} else if ok {
				won.Add(1)
			}
		}()
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Fatalf("%d claims won, want 1", won.Load())
	}
}
