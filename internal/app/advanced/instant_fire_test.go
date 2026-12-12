package advanced

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"

	"github.com/warmbly/warmbly/internal/errx"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

type instantCampaigns struct {
	repository.CampaignRepository
	steps []models.Sequence
	err   error
}

func (f instantCampaigns) GetSequencesRoutingByCampaignID(context.Context, uuid.UUID) ([]models.Sequence, error) {
	return f.steps, nil
}
func (f instantCampaigns) GetByID(context.Context, uuid.UUID) (*models.Campaign, error) {
	return nil, f.err
}

// instantProgress claims by a real compare-and-set, like the UPDATE it stands in for.
type instantProgress struct {
	repository.CampaignProgressRepository
	mu       sync.Mutex
	claimed  map[string]bool
	claims   atomic.Int32
	started  atomic.Int32
	finished []repository.InstantFireResult
	stampErr error
}

func (f *instantProgress) StartInstantFire(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string) error {
	f.started.Add(1)
	return nil
}
func (f *instantProgress) FinishInstantFire(_ context.Context, _, _, _ uuid.UUID, _ string, res repository.InstantFireResult) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finished = append(f.finished, res)
	return nil
}
func (f *instantProgress) RecordEmailSent(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) error {
	return f.stampErr
}

func (f *instantProgress) GetContactProgress(context.Context, uuid.UUID, uuid.UUID) ([]repository.CampaignContactProgress, error) {
	return nil, errors.New("not needed")
}
func (f *instantProgress) ClaimInstantFire(_ context.Context, c, ct, s uuid.UUID, kind string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := c.String() + ct.String() + s.String() + kind
	if f.claimed[k] {
		return false, nil
	}
	if f.claimed == nil {
		f.claimed = map[string]bool{}
	}
	f.claimed[k] = true
	f.claims.Add(1)
	return true, nil
}

type failingContacts struct{ repository.ContactRepository }

func (failingContacts) GetByID(context.Context, uuid.UUID) (*models.Contact, *errx.Error) {
	return nil, errx.New(errx.Internal, "db down")
}

// A fire that was claimed and then failed is reported, and the claim stays taken: the instant actions are
// at-most-once, so a second event of the same kind must not run the chain a second time.
func TestClaimedInstantFireThatFailsIsReportedAndNeverRetried(t *testing.T) {
	var buf bytes.Buffer
	prev := log.Logger
	log.Logger = zerolog.New(&buf)
	t.Cleanup(func() { log.Logger = prev })

	camp, contact, step, target := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	conditions, _ := json.Marshal(models.BranchConditions{Branches: []models.Branch{{BranchID: "b", TargetSequenceID: &target, Conditions: []models.BranchCondition{{Field: "opened", Operator: "ever"}}}}})
	progress := &instantProgress{}
	s := &service{
		campaignRepo:         instantCampaigns{steps: []models.Sequence{{ID: step, Kind: "email", Conditions: conditions}}},
		campaignProgressRepo: progress,
		contactRepo:          failingContacts{},
	}

	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); s.FireInstantActions(context.Background(), camp, contact, step, "open") }()
	}
	wg.Wait()

	if n := progress.claims.Load(); n != 1 {
		t.Fatalf("%d claims succeeded for one step and kind, want exactly 1", n)
	}
	out := buf.String()
	if strings.Count(out, "claimed fire did not complete") != 1 {
		t.Fatalf("the lost fire was not reported exactly once:\n%s", out)
	}
	for _, want := range []string{`"level":"error"`, `"stage":"contact_load"`, `"trigger":"open"`, camp.String(), contact.String()} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %s:\n%s", want, out)
		}
	}
}
