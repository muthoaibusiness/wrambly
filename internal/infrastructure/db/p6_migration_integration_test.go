//go:build pgintegration

package db

import (
	"context"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"

	"github.com/warmbly/warmbly/internal/testsupport/disposablepg"
)

const (
	beforeEventKey = 433 // last schema the previous release knows
	afterEventKey  = 436
)

func indexState(t *testing.T, c *pgx.Conn, name string) (exists, valid, unique, partial bool) {
	t.Helper()
	err := c.QueryRow(context.Background(), `SELECT true, i.indisvalid, i.indisunique, i.indpred IS NOT NULL
		FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = $1`, name).Scan(&exists, &valid, &unique, &partial)
	if err == pgx.ErrNoRows {
		return false, false, false, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return
}

func hasColumn(t *testing.T, c *pgx.Conn, table string) bool {
	t.Helper()
	var n int
	if err := c.QueryRow(context.Background(), `SELECT count(*) FROM information_schema.columns WHERE table_name=$1 AND column_name='event_key'`, table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// The expand-only change applied to a database the previous release is using, then rolled back, then applied again.
func TestEventKeyMigrationsUpgradeRollbackAndReapply(t *testing.T) {
	dsn := disposablepg.New(t)
	src, err := iofs.New(migrationsFS, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	m, err := openMigrate(src, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)

	if err := m.Migrate(beforeEventKey); err != nil {
		t.Fatalf("migrate to the previous release's schema: %v", err)
	}
	if hasColumn(t, c, "email_opens") || hasColumn(t, c, "email_link_clicks") {
		t.Fatal("the columns exist before their migration")
	}

	if err := m.Migrate(afterEventKey); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if v, dirty, err := m.Version(); err != nil || dirty || v != afterEventKey {
		t.Fatalf("version = %d dirty=%v err=%v", v, dirty, err)
	}
	for _, tc := range []struct{ index, table string }{{"idx_email_opens_event_key", "email_opens"}, {"idx_email_link_clicks_event_key", "email_link_clicks"}} {
		if !hasColumn(t, c, tc.table) {
			t.Fatalf("%s has no event_key", tc.table)
		}
		if ex, valid, uniq, part := indexState(t, c, tc.index); !ex || !valid || !uniq || !part {
			t.Fatalf("%s: exists=%v valid=%v unique=%v partial=%v", tc.index, ex, valid, uniq, part)
		}
	}

	if err := m.Migrate(beforeEventKey); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if hasColumn(t, c, "email_opens") || hasColumn(t, c, "email_link_clicks") {
		t.Fatal("rollback left a column behind")
	}
	if ex, _, _, _ := indexState(t, c, "idx_email_opens_event_key"); ex {
		t.Fatal("rollback left an index behind")
	}

	if err := m.Migrate(afterEventKey); err != nil {
		t.Fatalf("re-apply: %v", err)
	}
	if v, dirty, _ := m.Version(); dirty || v != afterEventKey {
		t.Fatalf("re-apply version = %d dirty=%v", v, dirty)
	}
}
