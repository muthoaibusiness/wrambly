//go:build pgintegration

// Package disposablepg hands a test its own empty database on a throwaway server.
// It refuses any server that was not started with p61.disposable=on, so a dev or
// production DSN in the environment can never be written to.
package disposablepg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const envDSN = "P61_DISPOSABLE_DSN"

// New creates an empty database on the disposable server and returns its DSN. It skips when the variable is unset.
func New(t *testing.T) string {
	t.Helper()
	raw := os.Getenv(envDSN)
	if raw == "" {
		t.Skip(envDSN + " not set")
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("bad %s", envDSN)
	}
	if h := u.Hostname(); h != "127.0.0.1" && h != "localhost" {
		t.Fatalf("refusing a non-loopback server")
	}
	if u.Port() == "15432" || u.Port() == "5432" {
		t.Fatalf("refusing a well-known port")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, raw)
	if err != nil {
		t.Fatalf("connect to the disposable server: %v", err)
	}
	defer admin.Close(ctx)
	var marker string
	if err := admin.QueryRow(ctx, "SELECT current_setting('p61.disposable', true)").Scan(&marker); err != nil || marker != "on" {
		t.Fatalf("refusing a server not started as disposable")
	}
	var b [6]byte
	_, _ = rand.Read(b[:])
	name := "p61_" + hex.EncodeToString(b[:])
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		c, cc := context.WithTimeout(context.Background(), 30*time.Second)
		defer cc()
		a, err := pgx.Connect(c, raw)
		if err != nil {
			return
		}
		defer a.Close(c)
		_, _ = a.Exec(c, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	u.Path = "/" + name
	return u.String()
}
