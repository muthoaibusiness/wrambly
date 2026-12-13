package repository

import (
	"strings"
	"testing"

	"github.com/warmbly/warmbly/internal/models"
)

// countSelectColumns counts the top-level, comma-separated expressions in a select list.
func countSelectColumns(list string) int {
	depth, n, seen := 0, 0, false
	for _, r := range list {
		switch {
		case r == '(':
			depth++
		case r == ')':
			depth--
		case r == ',' && depth == 0:
			n++
			seen = false
			continue
		}
		if !strings.ContainsRune(" \t\n", r) {
			seen = true
		}
	}
	if seen {
		n++
	}
	return n
}

type countingRow struct{ got int }

func (c *countingRow) Scan(dest ...any) error { c.got = len(dest); return nil }

// A select list and its scan destinations that drift apart compile and lint cleanly and fail at runtime.
func TestCampaignSelectMatchesScanDestinations(t *testing.T) {
	var c models.Campaign
	base := &countingRow{}
	if err := getCampaign(base, &c); err != nil {
		t.Fatal(err)
	}
	if want := countSelectColumns(CAMPAIGN_SELECT); base.got != want {
		t.Fatalf("CAMPAIGN_SELECT has %d columns but getCampaign scans %d", want, base.got)
	}

	full := &countingRow{}
	if err := getCampaignFull(full, &c); err != nil {
		t.Fatal(err)
	}
	if want := countSelectColumns(CAMPAIGN_SELECT_FULL); full.got != want {
		t.Fatalf("CAMPAIGN_SELECT_FULL has %d columns but getCampaignFull scans %d", want, full.got)
	}
}
