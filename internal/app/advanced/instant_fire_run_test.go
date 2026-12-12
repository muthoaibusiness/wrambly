package advanced

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/warmbly/warmbly/internal/errx"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

type chainCampaigns struct {
	repository.CampaignRepository
	steps    []models.Sequence
	campaign *models.Campaign
}

func (f chainCampaigns) GetSequencesRoutingByCampaignID(context.Context, uuid.UUID) ([]models.Sequence, error) {
	return f.steps, nil
}
func (f chainCampaigns) GetByID(context.Context, uuid.UUID) (*models.Campaign, error) {
	return f.campaign, nil
}

// chainContacts serves the one contact and lets a test decide what a tag update does.
type chainContacts struct {
	repository.ContactRepository
	contact *models.Contact
	update  func(context.Context) *errx.Error
}

func (f chainContacts) GetByID(context.Context, uuid.UUID) (*models.Contact, *errx.Error) {
	return f.contact, nil
}
func (f chainContacts) Update(ctx context.Context, _, _ string, _ uuid.UUID, _ *models.UpdateContact) (*models.Contact, *errx.Error) {
	return f.contact, f.update(ctx)
}

type fireFixture struct {
	camp, contact, step uuid.UUID
	progress            *instantProgress
	svc                 *service
}

// newFireFixture builds a step whose "opened" branch leads to one action node of the given type.
func newFireFixture(actionType string, update func(context.Context) *errx.Error) *fireFixture {
	f := &fireFixture{camp: uuid.New(), contact: uuid.New(), step: uuid.New(), progress: &instantProgress{}}
	node := uuid.New()
	org := uuid.New()
	cat := uuid.New()
	conditions, _ := json.Marshal(models.BranchConditions{Branches: []models.Branch{{BranchID: "b", TargetSequenceID: &node, Conditions: []models.BranchCondition{{Field: "opened", Operator: "ever"}}}}})
	action, _ := json.Marshal(models.ActionConfig{Type: actionType, CategoryID: &cat})
	f.svc = &service{
		campaignRepo: chainCampaigns{
			steps:    []models.Sequence{{ID: f.step, Kind: "email", Conditions: conditions}, {ID: node, Kind: "action", Action: action}},
			campaign: &models.Campaign{ID: f.camp, OrganizationID: &org},
		},
		campaignProgressRepo: f.progress,
		contactRepo:          chainContacts{contact: &models.Contact{ID: f.contact}, update: update},
	}
	return f
}

func (f *fireFixture) fire() {
	f.svc.FireInstantActions(context.Background(), f.camp, f.contact, f.step, "open")
}

func (f *fireFixture) only(t *testing.T) repository.InstantFireResult {
	t.Helper()
	f.progress.mu.Lock()
	defer f.progress.mu.Unlock()
	if len(f.progress.finished) != 1 || f.progress.started.Load() != 1 {
		t.Fatalf("a fire must be started and closed once, got %d started, %d closed", f.progress.started.Load(), len(f.progress.finished))
	}
	return f.progress.finished[0]
}

func TestInstantFireThatCompletesIsRecordedSucceeded(t *testing.T) {
	f := newFireFixture("noop", nil)
	f.fire()
	if r := f.only(t); r.Failed || r.NodesRun != 1 || r.NodesFailed != 0 {
		t.Fatalf("got %+v, want a clean run of one node", r)
	}
}

// A second event of the same kind finds the claim taken: nothing runs and nothing is recorded twice.
func TestInstantFireIsRecordedOncePerClaim(t *testing.T) {
	f := newFireFixture("noop", nil)
	f.fire()
	f.fire()
	f.only(t)
}

func TestInstantFireWhoseActionFailsIsRecordedFailedWithItsStage(t *testing.T) {
	f := newFireFixture("add_tag", func(context.Context) *errx.Error { return errx.New(errx.Internal, "crm down") })
	f.fire()
	r := f.only(t)
	if !r.Failed || r.Stage != "add_tag" || r.Class != "error" || r.NodesRun != 1 || r.NodesFailed != 1 {
		t.Fatalf("got %+v", r)
	}
}

// A stamp that cannot be written leaves the scheduler free to route the node again, so it is a failure of the fire.
func TestInstantFireWhoseStampFailsIsRecordedFailed(t *testing.T) {
	f := newFireFixture("noop", nil)
	f.progress.stampErr = context.DeadlineExceeded
	f.fire()
	if r := f.only(t); !r.Failed || r.Stage != "stamp" || r.Class != "timeout" {
		t.Fatalf("got %+v", r)
	}
}

// A hung action is cut at the fire's deadline, and the record of how it ended still lands.
func TestInstantFireThatHangsIsCutAtTheDeadlineAndRecordedTimeout(t *testing.T) {
	prev := instantFireTimeout
	instantFireTimeout = 50 * time.Millisecond
	t.Cleanup(func() { instantFireTimeout = prev })
	f := newFireFixture("add_tag", func(ctx context.Context) *errx.Error {
		<-ctx.Done()
		return errx.New(errx.Internal, ctx.Err().Error())
	})
	done := make(chan struct{})
	go func() { f.fire(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the fire was not bounded by its deadline")
	}
	if r := f.only(t); !r.Failed || r.Stage != "add_tag" {
		t.Fatalf("got %+v", r)
	}
}

// A node that panics still closes the run, and the panic is not swallowed.
func TestInstantFireThatPanicsIsRecordedAndRepanics(t *testing.T) {
	f := newFireFixture("add_tag", func(context.Context) *errx.Error { panic("boom") })
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the panic was swallowed")
			}
		}()
		f.fire()
	}()
	if r := f.only(t); !r.Failed || r.Class != "panic" {
		t.Fatalf("got %+v", r)
	}
}
