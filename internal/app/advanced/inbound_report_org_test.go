package advanced

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/warmbly/warmbly/internal/errx"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

type orgEmailRepo struct {
	repository.EmailRepository
	accounts map[uuid.UUID]*models.Email
	failID   uuid.UUID
}

func (r *orgEmailRepo) GetByID(_ context.Context, id uuid.UUID) (*models.Email, *errx.Error) {
	if id == r.failID {
		return nil, errx.New(errx.Internal, "db down")
	}
	a, ok := r.accounts[id]
	if !ok {
		return nil, errx.ErrNotFound
	}
	return a, nil
}

// campaignlessTasks adds the task read ingest uses to prove a task's mailbox belongs to the caller's organization.
type campaignlessTasks struct{ *bounceTaskRepo }

func (r campaignlessTasks) GetTask(context.Context, uuid.UUID) (*repository.Task, error) {
	return r.task, nil
}

func mailboxIn(org uuid.UUID) *models.Email { return &models.Email{OrganizationID: &org} }

type reportFixture struct {
	sender, receiver uuid.UUID
	tasks            *bounceTaskRepo
	emails           *orgEmailRepo
	events           *suppressionRepo
	svc              *service
}

func newReportFixture(senderOrg, receiverOrg uuid.UUID) *reportFixture {
	f := &reportFixture{sender: uuid.New(), receiver: uuid.New(), events: &suppressionRepo{}}
	f.tasks = &bounceTaskRepo{task: campaignSendTask(f.sender)}
	f.emails = &orgEmailRepo{accounts: map[uuid.UUID]*models.Email{f.sender: mailboxIn(senderOrg), f.receiver: mailboxIn(receiverOrg)}}
	f.svc = &service{taskRepo: campaignlessTasks{f.tasks}, emailRepo: f.emails, repo: f.events}
	return f
}

// A report that reached another mailbox of the sending organization is filed under that organization.
func TestReportOnAnotherMailboxOfTheSameOrganizationIsAccepted(t *testing.T) {
	org := uuid.New()
	f := newReportFixture(org, org)
	before := ReportOutcomeCount("bounce", reportCrossMailbox)

	if err := f.svc.RecordInboundBounce(context.Background(), f.receiver, "camp-1@sender.test", "lead@prospect.test", "550 no such user"); err != nil {
		t.Fatal(err)
	}
	if len(f.events.events) != 1 || f.events.events[0].OrganizationID != org {
		t.Fatalf("want one event for the sending organization, got %+v", f.events.events)
	}
	if len(f.events.suppressed) != 0 {
		t.Fatal("a report naming an address the send never went to suppressed it")
	}
	if ReportOutcomeCount("bounce", reportCrossMailbox) != before+1 {
		t.Fatal("the cross-mailbox acceptance was not counted")
	}
}

// A report that reached a mailbox of another organization is never attributed, and says so.
func TestReportOnAnotherOrganizationsMailboxIsRefused(t *testing.T) {
	f := newReportFixture(uuid.New(), uuid.New())
	bounceBefore := ReportOutcomeCount("bounce", reportCrossOrganization)
	complaintBefore := ReportOutcomeCount("complaint", reportCrossOrganization)

	if err := f.svc.RecordInboundBounce(context.Background(), f.receiver, "camp-1@sender.test", "lead@prospect.test", "550"); err != nil {
		t.Fatal(err)
	}
	if err := f.svc.RecordInboundComplaint(context.Background(), f.receiver, "camp-1@sender.test", "", "abuse"); err != nil {
		t.Fatal(err)
	}
	if len(f.events.events) != 0 || len(f.events.suppressed) != 0 {
		t.Fatalf("a foreign mailbox's report recorded %d events, suppressed %d", len(f.events.events), len(f.events.suppressed))
	}
	if f.tasks.campaignTasks != 0 {
		t.Fatal("a refused report was resolved past the organization check")
	}
	if ReportOutcomeCount("bounce", reportCrossOrganization) != bounceBefore+1 || ReportOutcomeCount("complaint", reportCrossOrganization) != complaintBefore+1 {
		t.Fatal("the refusals were not counted")
	}
}

func TestReportWhoseSendingMailboxIsGoneIsRefused(t *testing.T) {
	org := uuid.New()
	f := newReportFixture(org, org)
	delete(f.emails.accounts, f.sender)
	before := ReportOutcomeCount("bounce", reportSenderGone)

	if err := f.svc.RecordInboundBounce(context.Background(), f.receiver, "camp-1@sender.test", "lead@prospect.test", "550"); err != nil {
		t.Fatal(err)
	}
	if len(f.events.events) != 0 || ReportOutcomeCount("bounce", reportSenderGone) != before+1 {
		t.Fatal("a report with no sending mailbox was attributed or not counted")
	}
}

// A failed mailbox read is not evidence of a foreign mailbox: the report is redelivered.
func TestReportMailboxReadFailureIsRetried(t *testing.T) {
	org := uuid.New()
	f := newReportFixture(org, org)
	f.emails.failID = f.sender

	if err := f.svc.RecordInboundBounce(context.Background(), f.receiver, "camp-1@sender.test", "lead@prospect.test", "550"); err == nil || err.Code != errx.Internal {
		t.Fatalf("a failed sender lookup must be retried, got %v", err)
	}
	if err := f.svc.RecordInboundComplaint(context.Background(), f.receiver, "camp-1@sender.test", "", "abuse"); err == nil || err.Code != errx.Internal {
		t.Fatalf("a failed sender lookup must be retried for a complaint, got %v", err)
	}
}

// The same NDR synced twice, or into two mailboxes, carries one idempotency key, which the store keeps unique per organization.
func TestDuplicateNDRsShareOneIdempotencyKey(t *testing.T) {
	org := uuid.New()
	f := newReportFixture(org, org)
	for _, mailbox := range []uuid.UUID{f.sender, f.receiver, f.receiver} {
		if err := f.svc.RecordInboundBounce(context.Background(), mailbox, "<camp-1@sender.test>", "lead@prospect.test", "550"); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.events.events) != 3 {
		t.Fatalf("want 3 ingest calls, got %d", len(f.events.events))
	}
	for _, e := range f.events.events {
		if e.IdempotencyKey != "ndr:camp-1@sender.test" {
			t.Fatalf("idempotency key %q differs between deliveries of one NDR", e.IdempotencyKey)
		}
	}
}
