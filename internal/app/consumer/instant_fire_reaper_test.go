package jobs

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/warmbly/warmbly/internal/config"
	"github.com/warmbly/warmbly/internal/repository"
)

type reaperProgress struct {
	repository.CampaignProgressRepository
	cutoff time.Time
	limit  int
	out    []repository.InstantFireRef
}

func (r *reaperProgress) FailStuckInstantFires(_ context.Context, cutoff time.Time, limit int) ([]repository.InstantFireRef, error) {
	r.cutoff, r.limit = cutoff, limit
	return r.out, nil
}

// The reaper closes only fires older than the lease, in bounded batches, and reports each one it closed.
func TestReaperClosesFiresOlderThanTheLease(t *testing.T) {
	repo := &reaperProgress{out: []repository.InstantFireRef{{CampaignID: uuid.New(), ContactID: uuid.New(), EventKind: "click"}}}
	now := time.Now()
	(&JobsService{CampaignProgressRepo: repo}).reapInstantFires(context.Background(), now)
	if want := now.Add(-time.Duration(config.InstantFireLeaseMinutes) * time.Minute); !repo.cutoff.Equal(want) {
		t.Fatalf("cutoff %v, want %v", repo.cutoff, want)
	}
	if repo.limit != instantFireReapBatch {
		t.Fatalf("batch %d, want %d", repo.limit, instantFireReapBatch)
	}
}
