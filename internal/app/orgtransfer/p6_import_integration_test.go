//go:build pgintegration

package orgtransfer

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/warmbly/warmbly/internal/infrastructure/db"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
	"github.com/warmbly/warmbly/internal/testsupport/disposablepg"
)

// An overwrite import of an engagement row the destination already logged itself, under another id, must not
// abort on the event key: the key is left out of the statement, so the imported row arrives without one.
func TestOverwriteImportIgnoresTheSourceEventKeyOnRealPostgres(t *testing.T) {
	for _, name := range []string{"email_opens", "email_link_clicks"} {
		if !contains(TableByName[name].ResetOnImport, "event_key") {
			t.Fatalf("%s does not reset event_key on import", name)
		}
	}

	ctx := context.Background()
	dsn := disposablepg.New(t)
	if err := db.RunMigrations(dsn); err != nil {
		t.Fatal(err)
	}
	database, err := db.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(database.Close)

	user, org, camp, contact, seq, task := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO users(id, first_name, last_name, email) VALUES ($1,'A','B',$2)`, []any{user, user.String() + "@p61.test"}},
		{`INSERT INTO organizations(id, name, owner_user_id, slug) VALUES ($1,'p61',$2,$3)`, []any{org, user, org.String()}},
		{`INSERT INTO campaigns(id, user_id, organization_id, name, description, days, updated_at, created_at) VALUES ($1,$2,$3,'c','',127,now(),now())`, []any{camp, user, org}},
		{`INSERT INTO contacts(id, user_id, organization_id, first_name, last_name, email, company, phone, custom_fields) VALUES ($1,$2,$3,'x','y','l@p61.test','','','{}')`, []any{contact, user, org}},
		{`INSERT INTO sequences(id, campaign_id, organization_id, name, subject, body_plain, body_html) VALUES ($1,$2,$3,'s','s','','')`, []any{seq, camp, org}},
		// The destination logged this event itself, under its own row id.
		{`INSERT INTO email_opens(id, task_id, campaign_id, contact_id, sequence_id, opened_at, event_key) VALUES ($1,$2,$3,$4,$5,now(),'ev:same')`, []any{uuid.New(), task, camp, contact, seq}},
	} {
		if _, err := database.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	row, _ := json.Marshal(map[string]any{"id": uuid.New(), "task_id": task, "campaign_id": camp, "contact_id": contact, "sequence_id": seq,
		"opened_at": "2026-01-01T00:00:00Z", "event_key": "ev:same"})
	tab := TableByName["email_opens"]
	cols := []string{"id", "task_id", "campaign_id", "contact_id", "sequence_id", "opened_at"} // what importTable builds: event_key is reset
	tx, err := database.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	n, err := repository.NewOrgTransferRepository(database).InsertBatch(ctx, tx, "email_opens", cols, []json.RawMessage{row}, models.OrgImportConflictOverwrite, []string{"id"}, tab.OwnerScope(), org, nil, nil)
	if err != nil || n != 1 {
		t.Fatalf("overwrite import: inserted %d, err %v", n, err)
	}
	var withKey, without int
	_ = tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE event_key IS NOT NULL), count(*) FILTER (WHERE event_key IS NULL) FROM email_opens WHERE task_id=$1`, task).Scan(&withKey, &without)
	if withKey != 1 || without != 1 {
		t.Fatalf("keyed rows %d, unkeyed rows %d, want 1 and 1", withKey, without)
	}
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func seedEngagement(t *testing.T, ctx context.Context, d *db.DB, user, org uuid.UUID, withEngagement bool) {
	t.Helper()
	camp, contact, seq := uuid.New(), uuid.New(), uuid.New()
	qs := []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO users(id, first_name, last_name, email) VALUES ($1,'A','B',$2)`, []any{user, user.String() + "@p61.test"}},
		{`INSERT INTO organizations(id, name, owner_user_id, slug) VALUES ($1,'p61',$2,$3)`, []any{org, user, org.String()}},
	}
	if withEngagement {
		task := uuid.New()
		qs = append(qs,
			struct {
				sql  string
				args []any
			}{`INSERT INTO campaigns(id, user_id, organization_id, name, description, days, updated_at, created_at) VALUES ($1,$2,$3,'c','',127,now(),now())`, []any{camp, user, org}},
			struct {
				sql  string
				args []any
			}{`INSERT INTO contacts(id, user_id, organization_id, first_name, last_name, email, company, phone, custom_fields) VALUES ($1,$2,$3,'x','y','l@p61.test','','','{}')`, []any{contact, user, org}},
			struct {
				sql  string
				args []any
			}{`INSERT INTO sequences(id, campaign_id, organization_id, name, subject, body_plain, body_html) VALUES ($1,$2,$3,'s','s','','')`, []any{seq, camp, org}},
			struct {
				sql  string
				args []any
			}{`INSERT INTO email_opens(id, task_id, campaign_id, contact_id, sequence_id, opened_at, event_key) VALUES ($1,$2,$3,$4,$5,now(),'ev:open')`, []any{uuid.New(), task, camp, contact, seq}},
			struct {
				sql  string
				args []any
			}{`INSERT INTO email_link_clicks(id, task_id, campaign_id, contact_id, sequence_id, destination, clicked_at, event_key) VALUES ($1,$2,$3,$4,$5,'https://example.test/p',now(),'ev:click')`, []any{uuid.New(), task, camp, contact, seq}},
		)
	}
	for _, q := range qs {
		if _, err := d.Exec(ctx, q.sql, q.args...); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
}

func migratedDB(t *testing.T, ctx context.Context) *db.DB {
	t.Helper()
	dsn := disposablepg.New(t)
	if err := db.RunMigrations(dsn); err != nil {
		t.Fatal(err)
	}
	d, err := db.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	return d
}

// Export from one database and import into another through the real service: the archive carries the event key,
// the import leaves it empty, a re-import changes nothing, and the destination's own events never collide with it.
func TestExportImportThroughTheServiceOnRealPostgres(t *testing.T) {
	ctx := context.Background()
	src, dst := migratedDB(t, ctx), migratedDB(t, ctx)
	srcUser, srcOrg, dstUser, dstOrg := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	seedEngagement(t, ctx, src, srcUser, srcOrg, true)
	seedEngagement(t, ctx, dst, dstUser, dstOrg, false)

	var archive bytes.Buffer
	if _, err := NewService(repository.NewOrgTransferRepository(src), nil, nil, nil, InstanceInfo{}).ExportTo(ctx, srcOrg, ExportOptions{}, &archive, nil); err != nil {
		t.Fatalf("export: %v", err)
	}
	zr, err := zip.NewReader(bytes.NewReader(archive.Bytes()), int64(archive.Len()))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range zr.File {
		if !strings.Contains(f.Name, "email_opens") && !strings.Contains(f.Name, "email_link_clicks") {
			continue
		}
		rc, _ := f.Open()
		b, _ := io.ReadAll(rc)
		rc.Close()
		if len(b) > 0 && !strings.Contains(string(b), "event_key") {
			t.Fatalf("%s does not carry event_key", f.Name)
		}
	}

	svc := NewService(repository.NewOrgTransferRepository(dst), nil, nil, nil, InstanceInfo{})
	for i := 0; i < 2; i++ { // the second is a re-import of the same archive
		res, err := svc.ImportFrom(ctx, dstOrg, bytes.NewReader(archive.Bytes()), ImportOptions{Conflict: models.OrgImportConflictOverwrite, ActorUserID: dstUser}, nil)
		if err != nil {
			t.Fatalf("import %d: %v", i+1, err)
		}
		t.Logf("import %d row counts: opens=%d clicks=%d", i+1, res.RowCounts["email_opens"], res.RowCounts["email_link_clicks"])
	}

	var opens, clicks, keyed int
	if err := dst.QueryRow(ctx, `SELECT (SELECT count(*) FROM email_opens), (SELECT count(*) FROM email_link_clicks),
		(SELECT count(*) FROM email_opens WHERE event_key IS NOT NULL) + (SELECT count(*) FROM email_link_clicks WHERE event_key IS NOT NULL)`).Scan(&opens, &clicks, &keyed); err != nil {
		t.Fatal(err)
	}
	if opens != 1 || clicks != 1 || keyed != 0 {
		t.Fatalf("destination holds %d opens, %d clicks, %d keyed rows; want 1, 1, 0", opens, clicks, keyed)
	}
	// An event the destination logs itself under the source's key is a new event there, not a conflict.
	var task uuid.UUID
	_ = dst.QueryRow(ctx, `SELECT task_id FROM email_opens`).Scan(&task)
	if _, err := dst.Exec(ctx, `INSERT INTO email_opens(id, task_id, campaign_id, contact_id, sequence_id, opened_at, event_key)
		SELECT gen_random_uuid(), task_id, campaign_id, contact_id, sequence_id, now(), 'ev:open' FROM email_opens WHERE task_id=$1`, task); err != nil {
		t.Fatalf("destination event under the source's key: %v", err)
	}
}
