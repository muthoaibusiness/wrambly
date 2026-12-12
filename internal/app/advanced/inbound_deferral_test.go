package advanced

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/warmbly/warmbly/internal/errx"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

// deferralCampaigns says every campaign belongs to org.
type deferralCampaigns struct {
	repository.CampaignRepository
	org uuid.UUID
}

func (r deferralCampaigns) GetByID(_ context.Context, id uuid.UUID) (*models.Campaign, error) {
	return &models.Campaign{ID: id, OrganizationID: &r.org}, nil
}

// deferralContacts holds one contact of the organization, the lead the send went to.
type deferralContacts struct {
	repository.ContactRepository
	contact *models.Contact
	owned   bool
}

func (r deferralContacts) GetByID(context.Context, uuid.UUID) (*models.Contact, *errx.Error) {
	return r.contact, nil
}

func (r deferralContacts) GetByIDsAndOrganization(context.Context, uuid.UUID, []uuid.UUID) ([]models.Contact, *errx.Error) {
	if !r.owned {
		return nil, nil
	}
	return []models.Contact{*r.contact}, nil
}

type deferralFixture struct {
	*reportFixture
	campaign, contact uuid.UUID
}

func newDeferralFixture(senderOrg, receiverOrg, campaignOrg uuid.UUID, contactInOrg bool) *deferralFixture {
	f := &deferralFixture{reportFixture: newReportFixture(senderOrg, receiverOrg), campaign: uuid.New(), contact: uuid.New()}
	f.tasks.campaignTask = &repository.CampaignTask{TaskID: f.tasks.task.ID, CampaignID: &f.campaign, ContactID: &f.contact}
	f.svc.campaignRepo = deferralCampaigns{org: campaignOrg}
	f.svc.contactRepo = deferralContacts{contact: &models.Contact{ID: f.contact, Email: "lead@prospect.test"}, owned: contactInOrg}
	return f
}

func (f *deferralFixture) defer_(notice string) *errx.Error {
	return f.svc.RecordInboundDeferral(context.Background(), f.receiver, "camp-1@sender.test", "someone-else@elsewhere.test", "4.4.1 connection timed out", notice)
}

// A delay notice is recorded as evidence on the send, and as nothing else: the address is not suppressed, nothing
// is counted against the campaign and the notice's own recipient never replaces the contact's.
func TestDeferralIsRecordedAsEvidenceOnly(t *testing.T) {
	org := uuid.New()
	f := newDeferralFixture(org, org, org, true)
	if err := f.defer_("<notice-1@mx.test>"); err != nil {
		t.Fatal(err)
	}
	if len(f.events.events) != 1 {
		t.Fatalf("want one event, got %d", len(f.events.events))
	}
	e := f.events.events[0]
	if e.EventType != models.DeliverabilityEventDeferral || e.OrganizationID != org || e.IdempotencyKey != "ndr-defer:camp-1@sender.test:<notice-1@mx.test>" {
		t.Fatalf("unexpected event %+v", e)
	}
	if e.RecipientEmail != "lead@prospect.test" || e.ContactID == nil || *e.ContactID != f.contact {
		t.Fatalf("the event must name the contact, not the notice's address: %+v", e)
	}
	if len(f.events.suppressed) != 0 {
		t.Fatal("a deferral suppressed an address")
	}
}

// The same notice synced again is one row; the server's next delay notice is another.
func TestDeferralKeyNamesTheNotice(t *testing.T) {
	org := uuid.New()
	f := newDeferralFixture(org, org, org, true)
	for _, n := range []string{"a", "a", "b"} {
		_ = f.defer_(n)
	}
	keys := map[string]int{}
	for _, e := range f.events.events {
		keys[e.IdempotencyKey]++
	}
	if len(keys) != 2 || keys["ndr-defer:camp-1@sender.test:a"] != 2 {
		t.Fatalf("keys %v: a repeat must reuse its key so the store drops it, and a new notice must not", keys)
	}
}

// A notice that reached another organization's mailbox, or names a campaign or contact outside the mailbox's
// organization, stores nothing.
func TestDeferralNeverCrossesOrganizations(t *testing.T) {
	a, b := uuid.New(), uuid.New()
	for name, f := range map[string]*deferralFixture{
		"mailbox of another organization": newDeferralFixture(a, b, a, true),
		"campaign of another one":         newDeferralFixture(a, a, b, true),
		"contact of another one":          newDeferralFixture(a, a, a, false),
	} {
		if err := f.defer_("n"); err != nil {
			t.Errorf("%s: a refusal is acknowledged, got %v", name, err)
		}
		if len(f.events.events) != 0 {
			t.Errorf("%s: stored %d events", name, len(f.events.events))
		}
	}
}

// Warmup sends, unknown ids, non-campaign tasks and notices with no id do nothing.
func TestDeferralIgnoresWhatItCannotAttribute(t *testing.T) {
	org := uuid.New()
	f := newDeferralFixture(org, org, org, true)
	f.tasks.task.TaskType = models.TaskTypeWarmup
	_ = f.defer_("n")
	f = newDeferralFixture(org, org, org, true)
	f.tasks.task = nil
	_ = f.defer_("n")
	f = newDeferralFixture(org, org, org, true)
	f.tasks.campaignTask = nil
	_ = f.defer_("n")
	f = newDeferralFixture(org, org, org, true)
	_ = f.svc.RecordInboundDeferral(context.Background(), f.receiver, "camp-1@sender.test", "", "r", "")
	if len(f.events.events) != 0 {
		t.Fatal("an unattributable notice was stored")
	}
}

// A technical failure is returned so the bus redelivers the notice.
func TestDeferralRetriesATechnicalFailure(t *testing.T) {
	org := uuid.New()
	f := newDeferralFixture(org, org, org, true)
	f.tasks.taskErr = errors.New("connection reset")
	if f.defer_("n") == nil {
		t.Fatal("a failed task lookup was swallowed")
	}
	f = newDeferralFixture(org, org, org, true)
	f.tasks.campaignErr = errors.New("db down")
	if f.defer_("n") == nil {
		t.Fatal("a failed campaign task lookup was swallowed")
	}
}
