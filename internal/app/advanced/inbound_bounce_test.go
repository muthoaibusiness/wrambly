package advanced

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/warmbly/warmbly/internal/errx"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

type bounceTaskRepo struct {
	repository.TaskRepository
	task          *repository.Task
	taskErr       error
	campaignTask  *repository.CampaignTask
	campaignErr   error
	campaignTasks int
	spans         bool
	spansErr      error
}

func (r *bounceTaskRepo) MessageIDSpansAccounts(context.Context, string) (bool, error) {
	return r.spans, r.spansErr
}

func (r *bounceTaskRepo) GetTaskByMessageID(context.Context, string) (*repository.Task, error) {
	return r.task, r.taskErr
}

func (r *bounceTaskRepo) GetCampaignTask(context.Context, uuid.UUID) (*repository.CampaignTask, error) {
	r.campaignTasks++
	return r.campaignTask, r.campaignErr
}

// bounceEmailRepo fails the lookup that comes AFTER the warmup gate, so a test
// can tell "refused as warmup" from "got further and then stopped". With no
// account or error configured it reports the mailbox as gone (NotFound), the
// genuine-no-match shape; set account/err to drive the other branches.
type bounceEmailRepo struct {
	repository.EmailRepository
	reads   int
	account *models.Email
	err     *errx.Error
}

func (r *bounceEmailRepo) GetByID(context.Context, uuid.UUID) (*models.Email, *errx.Error) {
	r.reads++
	if r.account == nil && r.err == nil {
		return nil, errx.ErrNotFound
	}
	return r.account, r.err
}

// bounceContactRepo drives the contact lookup so a test can separate a technical
// read failure from a pruned contact.
type bounceContactRepo struct {
	repository.ContactRepository
	contact *models.Contact
	err     *errx.Error
}

func (r *bounceContactRepo) GetByID(context.Context, uuid.UUID) (*models.Contact, *errx.Error) {
	return r.contact, r.err
}

// A warmup send's NDR resolves to a task exactly like a campaign send's, because
// warmup stamps tasks.message_id too. Attributing it suppressed a pool
// partner's address in the customer's list and recorded a bounce against their
// deliverability, where it fed the breaker.
func TestRecordInboundBounceRefusesWarmupSends(t *testing.T) {
	mailbox := uuid.New()
	tasks := &bounceTaskRepo{task: &repository.Task{
		ID:             uuid.New(),
		TaskType:       models.TaskTypeWarmup,
		EmailAccountID: mailbox,
		MessageID:      "<warm-1@sender.test>",
	}}
	emails := &bounceEmailRepo{}
	s := &service{taskRepo: tasks, emailRepo: emails}

	if err := s.RecordInboundBounce(context.Background(), mailbox, "warm-1@sender.test", "partner@pool.test", "550 mailbox unavailable"); err != nil {
		t.Fatalf("a warmup NDR should be dropped quietly, got %v", err)
	}
	if emails.reads != 0 {
		t.Fatal("a warmup NDR was carried past the gate and into deliverability ingest")
	}
	if tasks.campaignTasks != 0 {
		t.Fatal("a warmup NDR should not be looked up as a campaign send")
	}
}

// The same NDR for a real send still has to be attributed, or the gate has
// bought silence at the cost of campaign bounce tracking.
func TestRecordInboundBounceStillAttributesRealSends(t *testing.T) {
	mailbox := uuid.New()
	tasks := &bounceTaskRepo{task: &repository.Task{
		ID:             uuid.New(),
		TaskType:       "campaign",
		EmailAccountID: mailbox,
		MessageID:      "<camp-1@sender.test>",
	}}
	emails := &bounceEmailRepo{}
	s := &service{taskRepo: tasks, emailRepo: emails}

	// The mailbox lookup refuses, so ingest stops there; reaching it at all is
	// what this asserts.
	_ = s.RecordInboundBounce(context.Background(), mailbox, "camp-1@sender.test", "lead@prospect.test", "550 no such user")
	if emails.reads == 0 {
		t.Fatal("a campaign NDR was dropped by the warmup gate")
	}
}

type copyBounceProgress struct {
	repository.CampaignProgressRepository
	copies map[string]uuid.UUID
}

func (r copyBounceProgress) MarkLeadCCBounced(_ context.Context, _, _ uuid.UUID, address string) (*uuid.UUID, error) {
	if id, ok := r.copies[address]; ok {
		return &id, nil
	}
	return nil, nil
}

type copyBounceCampaigns struct {
	repository.CampaignRepository
	cc, bcc []string
}

func (r copyBounceCampaigns) GetByID(_ context.Context, id uuid.UUID) (*models.Campaign, error) {
	return &models.Campaign{ID: id, CC: r.cc, BCC: r.bcc}, nil
}

func campaignSendTask(mailbox uuid.UUID) *repository.Task {
	return &repository.Task{
		ID:             uuid.New(),
		TaskType:       "campaign",
		EmailAccountID: mailbox,
		MessageID:      "<camp-1@sender.test>",
	}
}

// A technical failure resolving the original Message-ID (connection reset,
// statement timeout) is not evidence the id is unknown. It must surface as an
// error so the event is redelivered, not be swallowed as a no-match.
func TestRecordInboundBounceRetriesOnTaskLookupFailure(t *testing.T) {
	tasks := &bounceTaskRepo{taskErr: errors.New("connection reset")}
	emails := &bounceEmailRepo{}
	s := &service{taskRepo: tasks, emailRepo: emails}

	if err := s.RecordInboundBounce(context.Background(), uuid.New(), "camp-1@sender.test", "lead@prospect.test", "550"); err == nil {
		t.Fatal("a technical task lookup failure must surface an error for retry")
	}
	if emails.reads != 0 {
		t.Fatal("a failed task lookup should not reach the mailbox lookup")
	}
}

// A genuine no-match (no task carries the id: a non-Warmbly or pruned send) is a
// decision, not a failure: it acks with nil so the bus does not loop on it.
func TestRecordInboundBounceAcksGenuineNoMatch(t *testing.T) {
	tasks := &bounceTaskRepo{task: nil} // (nil, nil): no matching row
	emails := &bounceEmailRepo{}
	s := &service{taskRepo: tasks, emailRepo: emails}

	if err := s.RecordInboundBounce(context.Background(), uuid.New(), "nope@sender.test", "lead@prospect.test", "550"); err != nil {
		t.Fatalf("a genuine no-match should ack with nil, got %v", err)
	}
	if emails.reads != 0 {
		t.Fatal("a no-match should not reach the mailbox lookup")
	}
}

// A technical read of the sending mailbox retries; a mailbox that is genuinely
// gone (NotFound) acks with nil.
func TestRecordInboundBounceClassifiesMailboxLookup(t *testing.T) {
	mailbox := uuid.New()

	techEmails := &bounceEmailRepo{err: errx.InternalError()}
	s := &service{taskRepo: &bounceTaskRepo{task: campaignSendTask(mailbox)}, emailRepo: techEmails}
	if err := s.RecordInboundBounce(context.Background(), mailbox, "camp-1@sender.test", "lead@prospect.test", "550"); err == nil {
		t.Fatal("a technical mailbox read failure must surface an error for retry")
	}

	goneEmails := &bounceEmailRepo{err: errx.ErrNotFound}
	s = &service{taskRepo: &bounceTaskRepo{task: campaignSendTask(mailbox)}, emailRepo: goneEmails}
	if err := s.RecordInboundBounce(context.Background(), mailbox, "camp-1@sender.test", "lead@prospect.test", "550"); err != nil {
		t.Fatalf("a mailbox that no longer exists should ack with nil, got %v", err)
	}
}

// A technical failure resolving the campaign send is returned for retry rather
// than ingesting the bounce half-attributed.
func TestRecordInboundBounceRetriesOnCampaignTaskFailure(t *testing.T) {
	mailbox, org := uuid.New(), uuid.New()
	emails := &bounceEmailRepo{account: &models.Email{ID: mailbox, OrganizationID: &org}}
	tasks := &bounceTaskRepo{task: campaignSendTask(mailbox), campaignErr: errors.New("statement timeout")}
	s := &service{taskRepo: tasks, emailRepo: emails}

	if err := s.RecordInboundBounce(context.Background(), mailbox, "lead@prospect.test", "lead@prospect.test", "550"); err == nil {
		t.Fatal("a technical campaign-task lookup failure must surface an error for retry")
	}
}

// A technical failure reading the contact is returned for retry.
func TestRecordInboundBounceRetriesOnContactFailure(t *testing.T) {
	mailbox, org, contactID, campaignID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	task := campaignSendTask(mailbox)
	emails := &bounceEmailRepo{account: &models.Email{ID: mailbox, OrganizationID: &org}}
	tasks := &bounceTaskRepo{task: task, campaignTask: &repository.CampaignTask{TaskID: task.ID, CampaignID: &campaignID, ContactID: &contactID}}
	contacts := &bounceContactRepo{err: errx.InternalError()}
	s := &service{taskRepo: tasks, emailRepo: emails, contactRepo: contacts}

	if err := s.RecordInboundBounce(context.Background(), mailbox, "camp-1@sender.test", "", "550"); err == nil {
		t.Fatal("a technical contact read failure must surface an error for retry")
	}
}

// Complaint ingestion classifies the same way: a technical task lookup failure
// retries, a genuine no-match acks.
func TestRecordInboundComplaintRetriesOnTaskLookupFailure(t *testing.T) {
	tasks := &bounceTaskRepo{taskErr: errors.New("connection reset")}
	emails := &bounceEmailRepo{}
	s := &service{taskRepo: tasks, emailRepo: emails}

	if err := s.RecordInboundComplaint(context.Background(), uuid.New(), "camp-1@sender.test", "lead@prospect.test", "fbl"); err == nil {
		t.Fatal("a technical task lookup failure must surface an error for retry")
	}
	if emails.reads != 0 {
		t.Fatal("a failed task lookup should not reach the mailbox lookup")
	}
}

func TestRecordInboundComplaintAcksGenuineNoMatch(t *testing.T) {
	tasks := &bounceTaskRepo{task: nil}
	emails := &bounceEmailRepo{}
	s := &service{taskRepo: tasks, emailRepo: emails}

	if err := s.RecordInboundComplaint(context.Background(), uuid.New(), "nope@sender.test", "lead@prospect.test", "fbl"); err != nil {
		t.Fatalf("a genuine no-match should ack with nil, got %v", err)
	}
}

// A technical contact read retries; a contact genuinely pruned (NotFound) acks
// with nil and attributes nothing, preserving the resolved-send-only rule.
func TestRecordInboundComplaintClassifiesContactLookup(t *testing.T) {
	mailbox, org, contactID, campaignID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	task := campaignSendTask(mailbox)
	mkTasks := func() *bounceTaskRepo {
		return &bounceTaskRepo{task: task, campaignTask: &repository.CampaignTask{TaskID: task.ID, CampaignID: &campaignID, ContactID: &contactID}}
	}
	mkEmails := func() *bounceEmailRepo {
		return &bounceEmailRepo{account: &models.Email{ID: mailbox, OrganizationID: &org}}
	}

	s := &service{taskRepo: mkTasks(), emailRepo: mkEmails(), contactRepo: &bounceContactRepo{err: errx.InternalError()}}
	if err := s.RecordInboundComplaint(context.Background(), mailbox, "camp-1@sender.test", "", "fbl"); err == nil {
		t.Fatal("a technical contact read failure must surface an error for retry")
	}

	s = &service{taskRepo: mkTasks(), emailRepo: mkEmails(), contactRepo: &bounceContactRepo{err: errx.ErrNotFound}}
	if err := s.RecordInboundComplaint(context.Background(), mailbox, "camp-1@sender.test", "", "fbl"); err != nil {
		t.Fatalf("a pruned contact should ack with nil, got %v", err)
	}
}

// A DSN naming someone copied on the send bounces that copy, not the lead; an
// address nobody copied (a forward, an alias) stays the lead's as before.
func TestCopyBounceOwnerTellsACopyFromTheLead(t *testing.T) {
	lead, copied := uuid.New(), uuid.New()
	s := &service{
		campaignProgressRepo: copyBounceProgress{copies: map[string]uuid.UUID{"jonas@acme.test": copied}},
		campaignRepo:         copyBounceCampaigns{cc: []string{"Boss <boss@acme.test>"}, bcc: []string{"crm@acme.test"}},
	}
	for _, tc := range []struct {
		address string
		owner   *uuid.UUID
		isCopy  bool
	}{
		{"jonas@acme.test", &copied, true},
		{"BOSS@acme.test", nil, true},
		{"crm@acme.test", nil, true},
		{"forwarded@elsewhere.test", &lead, false},
	} {
		owner, isCopy := s.copyBounceOwner(context.Background(), uuid.New(), lead, tc.address)
		if isCopy != tc.isCopy || (owner == nil) != (tc.owner == nil) || (owner != nil && *owner != *tc.owner) {
			t.Errorf("%s: owner %v copy %v, want %v %v", tc.address, owner, isCopy, tc.owner, tc.isCopy)
		}
	}
}

func TestResolveBounceTarget(t *testing.T) {
	lead, copied := uuid.New(), uuid.New()
	owner := func(address string) (*uuid.UUID, bool) {
		switch address {
		case "boss@acme.test":
			return nil, true
		case "jonas@acme.test":
			return &copied, true
		}
		return &lead, false
	}
	for _, tc := range []struct {
		name, reported, contact string
		email                   string
		contactID               *uuid.UUID
		suffix                  string
		blocked                 bool
	}{
		{"report names the contact", "Lead@Acme.test", "lead@acme.test", "lead@acme.test", &lead, "", false},
		{"report names nobody", "", "lead@acme.test", "lead@acme.test", &lead, "", false},
		{"recorded copy recipient", "boss@acme.test", "lead@acme.test", "boss@acme.test", nil, ":boss@acme.test", false},
		{"recorded copy with its own contact", "jonas@acme.test", "lead@acme.test", "jonas@acme.test", &copied, ":jonas@acme.test", false},
		{"forwarding hop or forged address", "victim@other.test", "lead@acme.test", "lead@acme.test", &lead, "", true},
		{"contact has no address", "victim@other.test", "", "victim@other.test", nil, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveBounceTarget(tc.reported, tc.contact, lead, owner)
			if got.email != tc.email || got.keySuffix != tc.suffix || got.blocked != tc.blocked || (got.contactID == nil) != (tc.contactID == nil) || (got.contactID != nil && *got.contactID != *tc.contactID) {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

// A Message-ID carried by tasks of more than one mailbox is never attributed; a failed check is redelivered.
func TestRecordInboundBounceRefusesAmbiguousMessageID(t *testing.T) {
	mailbox := uuid.New()
	task := &repository.Task{ID: uuid.New(), TaskType: "campaign", EmailAccountID: mailbox, MessageID: "<dup@sender.test>"}
	emails := &bounceEmailRepo{}

	s := &service{taskRepo: &bounceTaskRepo{task: task, spans: true}, emailRepo: emails}
	if err := s.RecordInboundBounce(context.Background(), mailbox, "dup@sender.test", "lead@prospect.test", "550 no such user"); err != nil || emails.reads != 0 {
		t.Fatalf("ambiguous id: err %v, reads %d (must stop before attribution)", err, emails.reads)
	}
	if err := s.RecordInboundComplaint(context.Background(), mailbox, "dup@sender.test", "", "abuse"); err != nil || emails.reads != 0 {
		t.Fatalf("ambiguous id complaint: err %v, reads %d", err, emails.reads)
	}

	s = &service{taskRepo: &bounceTaskRepo{task: task, spansErr: errors.New("db down")}, emailRepo: emails}
	if err := s.RecordInboundBounce(context.Background(), mailbox, "dup@sender.test", "lead@prospect.test", "550"); err == nil || err.Code != errx.Internal {
		t.Fatalf("a failed uniqueness check must be retried, got %v", err)
	}
}

// The refusal is visible: one warning per report with its kind, mailbox and Message-ID.
func TestAmbiguousMessageIDRefusalIsLogged(t *testing.T) {
	var buf bytes.Buffer
	prev := log.Logger
	log.Logger = zerolog.New(&buf)
	t.Cleanup(func() { log.Logger = prev })

	mailbox := uuid.New()
	task := &repository.Task{ID: uuid.New(), TaskType: "campaign", EmailAccountID: mailbox, MessageID: "<dup@sender.test>"}
	s := &service{taskRepo: &bounceTaskRepo{task: task, spans: true}, emailRepo: &bounceEmailRepo{}}
	_ = s.RecordInboundBounce(context.Background(), mailbox, "dup@sender.test", "lead@prospect.test", "550")
	_ = s.RecordInboundComplaint(context.Background(), mailbox, "dup@sender.test", "", "abuse")

	out := buf.String()
	for _, want := range []string{`"level":"warn"`, `"report":"bounce"`, `"report":"complaint"`, `"email_account_id":"` + mailbox.String() + `"`, `"message_id":"dup@sender.test"`} {
		if !strings.Contains(out, want) {
			t.Errorf("log %q lacks %s", out, want)
		}
	}
	if strings.Contains(out, "lead@prospect.test") {
		t.Error("the log carries a recipient address")
	}
}

// A blocked report records the bounce event and suppresses nobody; the same bounce unblocked suppresses the address.
func TestSuppressionBlockedRecordsButDoesNotSuppress(t *testing.T) {
	for _, tc := range []struct {
		name     string
		blocked  bool
		suppress int
	}{{"report names an address the send never went to", true, 0}, {"report names the contact", false, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &suppressionRepo{}
			req := &models.IngestDeliverabilityEventRequest{
				EventType: models.DeliverabilityEventBounce, RecipientEmail: recipient,
				Reason: "550 5.1.1 User unknown", SuppressionBlocked: tc.blocked,
			}
			if err := (&service{repo: repo}).IngestDeliverabilityEvent(context.Background(), uuid.New(), req); err != nil {
				t.Fatal(err)
			}
			if len(repo.events) != 1 || len(repo.suppressed) != tc.suppress {
				t.Fatalf("events %d, suppressed %d, want 1 and %d", len(repo.events), len(repo.suppressed), tc.suppress)
			}
		})
	}
}
