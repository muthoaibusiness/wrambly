//go:build pgintegration

package db

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"

	"github.com/warmbly/warmbly/internal/testsupport/disposablepg"
)

// What the branch's own 431 did before it became 432: the state of a dev database that applied it.
const oldBranch431 = `ALTER TABLE organizations ADD COLUMN IF NOT EXISTS disabled_features text[] NOT NULL DEFAULT '{}';`

// fingerprint is every public column, constraint and index, sorted, so two schemas compare as text.
func fingerprint(t *testing.T, c *pgx.Conn) string {
	t.Helper()
	rows, err := c.Query(context.Background(), `
		SELECT 'col '||table_name||'.'||column_name||' '||data_type||' '||is_nullable||' '||coalesce(column_default,'') FROM information_schema.columns WHERE table_schema='public'
		UNION ALL SELECT 'con '||conrelid::regclass||' '||conname||' '||pg_get_constraintdef(oid) FROM pg_constraint WHERE connamespace='public'::regnamespace
		UNION ALL SELECT 'idx '||indexdef FROM pg_indexes WHERE schemaname='public'
		ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		b.WriteString(s + "\n")
	}
	return b.String()
}

type devDB struct {
	m *migrate.Migrate
	c *pgx.Conn
}

func openDev(t *testing.T) devDB {
	t.Helper()
	dsn := disposablepg.New(t)
	src, err := iofs.New(migrationsFS, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	m, err := openMigrate(src, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	return devDB{m, c}
}

// atVersion is a database migrated to v by the real source.
func atVersion(t *testing.T, v uint) devDB {
	d := openDev(t)
	if err := d.m.Migrate(v); err != nil {
		t.Fatal(err)
	}
	return d
}

// asTheDevDB is the dev database: schema through 430, the old 431 applied and recorded as version 431.
func asTheDevDB(t *testing.T) devDB {
	d := atVersion(t, 430)
	if _, err := d.c.Exec(context.Background(), oldBranch431); err != nil {
		t.Fatal(err)
	}
	if err := d.m.Force(431); err != nil {
		t.Fatal(err)
	}
	return d
}

func graphkitSQL(t *testing.T) string {
	b, err := migrationsFS.ReadFile("migrations/000431_graphkit_vendor_link.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func finish(t *testing.T, d devDB) {
	t.Helper()
	if err := d.m.Migrate(afterEventKey); err != nil {
		t.Fatalf("migrate to head: %v", err)
	}
	if v, dirty, err := d.m.Version(); err != nil || dirty || v != afterEventKey {
		t.Fatalf("version = %d dirty=%v err=%v", v, dirty, err)
	}
}

// Leaving the dev database alone: the migrations run clean, and the schema is missing what main's 431 adds.
func TestDevStateLeftAloneSkipsGraphkit(t *testing.T) {
	d := asTheDevDB(t)
	finish(t, d)
	want := fingerprint(t, atVersion(t, afterEventKey).c)
	got := fingerprint(t, d.c)
	if got == want {
		t.Fatal("expected the schema to differ from a fresh one")
	}
	if strings.Contains(got, "auto_add") || strings.Contains(got, "'graphkit'") {
		t.Fatal("graphkit's 431 was applied")
	}
}

// Option B: apply main's 431 by hand, then let the app migrate. No version is forced.
func TestDevStateOptionBApplyGraphkitThenMigrate(t *testing.T) {
	d := asTheDevDB(t)
	if _, err := d.c.Exec(context.Background(), graphkitSQL(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.c.Exec(context.Background(), graphkitSQL(t)); err != nil {
		t.Fatalf("main's 431 must replay: %v", err)
	}
	finish(t, d)
	if got, want := fingerprint(t, d.c), fingerprint(t, atVersion(t, afterEventKey).c); got != want {
		t.Fatalf("schema differs from a fresh one:\n%s\n--- want\n%s", got, want)
	}
	// Rollback to what the previous release knows (432), then forward again.
	if err := d.m.Migrate(beforeEventKey); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if got, want := fingerprint(t, d.c), fingerprint(t, atVersion(t, beforeEventKey).c); got != want {
		t.Fatal("rollback to 432 does not match a fresh 432")
	}
	finish(t, d)
}

// Option A: record version 430 and let the app replay 431 and on.
func TestDevStateOptionAForceBackThenMigrate(t *testing.T) {
	d := asTheDevDB(t)
	if err := d.m.Force(430); err != nil {
		t.Fatal(err)
	}
	finish(t, d)
	if got, want := fingerprint(t, d.c), fingerprint(t, atVersion(t, afterEventKey).c); got != want {
		t.Fatalf("schema differs from a fresh one:\n%s", got)
	}
}
