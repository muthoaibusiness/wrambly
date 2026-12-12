//go:build pgintegration

package jobs

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/warmbly/warmbly/internal/app/instancesettings"
	"github.com/warmbly/warmbly/internal/app/webhook"
	"github.com/warmbly/warmbly/internal/infrastructure/db"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
	"github.com/warmbly/warmbly/internal/testsupport/disposablepg"
)

// A delivery already made for an event survives the retention sweep for as long as that event can still be
// replayed, so a replay finds it and sends nothing a second time, whatever window the operator chose.
func TestWebhookDeliveryOutlivesTheReplayHorizonOnRealPostgres(t *testing.T) {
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

	user, org := uuid.New(), uuid.New()
	for _, q := range []string{
		`INSERT INTO users(id, first_name, last_name, email) VALUES ('` + user.String() + `','A','B','` + user.String() + `@p61.test')`,
		`INSERT INTO organizations(id, name, owner_user_id, slug) VALUES ('` + org.String() + `','p61','` + user.String() + `','` + org.String() + `')`,
		`INSERT INTO webhook_endpoints(id, organization_id, url, secret, event_types, enabled, verified_at)
			VALUES (gen_random_uuid(),'` + org.String() + `','https://example.test/h','s',ARRAY['campaign.email_opened'],true,now())`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	svc := webhook.NewService(repository.NewWebhookRepository(pool))
	eventID := uuid.New()
	dispatch := func() {
		t.Helper()
		if _, err := svc.Dispatch(repository.WithEffectEventID(ctx, eventID), org, models.WebhookEventCampaignEmailOpened, map[string]string{"k": "v"}); err != nil {
			t.Fatal(err)
		}
	}
	count := func() (n, pending int) {
		_ = pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE status='pending') FROM webhook_deliveries`).Scan(&n, &pending)
		return
	}

	dispatch()
	// The delivery was made two days ago; the operator keeps settled deliveries for one day.
	if _, err := pool.Exec(ctx, `UPDATE webhook_deliveries SET status='delivered', updated_at = now() - interval '2 days'`); err != nil {
		t.Fatal(err)
	}
	windows := instancesettings.DefaultRetention()
	windows.WebhookDeliveryDays = 1
	if err := NewTableRetentionJob(repository.NewTableRetentionRepository(pool), fixedRetention(windows)).Run(ctx); err != nil {
		t.Fatal(err)
	}

	dispatch() // the dead-letter queue replays the event, still inside the bus's 7 day horizon
	if n, pending := count(); n != 1 || pending != 0 {
		t.Fatalf("after the replay: %d deliveries, %d of them pending; want the one settled delivery and nothing new to send", n, pending)
	}
}
