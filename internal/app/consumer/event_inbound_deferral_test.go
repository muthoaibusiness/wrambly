package jobs

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/warmbly/warmbly/internal/errx"
	"github.com/warmbly/warmbly/internal/models"
)

type deferralAdvanced struct {
	fakeInboundAdvanced
	got  *models.JobEventInboundDeferral
	fail *errx.Error
}

func (f *deferralAdvanced) RecordInboundDeferral(_ context.Context, id uuid.UUID, orig, recipient, reason, notice string) *errx.Error {
	f.got = &models.JobEventInboundDeferral{EmailID: id, OriginalMessageID: orig, FailedRecipient: recipient, Reason: reason, NoticeID: notice}
	return f.fail
}

func TestHandleInboundDeferralPassesTheNoticeThrough(t *testing.T) {
	f := &deferralAdvanced{}
	s := &JobsService{AdvancedService: f}
	e := &models.JobEventInboundDeferral{EmailID: uuid.New(), OriginalMessageID: "m@x", FailedRecipient: "a@b", Reason: "4.4.1", NoticeID: "n1"}
	if err := s.HandleInboundDeferral(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	if f.got == nil || f.got.NoticeID != "n1" || f.got.OriginalMessageID != "m@x" || f.got.EmailID != e.EmailID {
		t.Fatalf("got %+v", f.got)
	}
}

func TestHandleInboundDeferralReturnsATechnicalFailureForRedelivery(t *testing.T) {
	s := &JobsService{AdvancedService: &deferralAdvanced{fail: errx.InternalError()}}
	if err := s.HandleInboundDeferral(context.Background(), &models.JobEventInboundDeferral{EmailID: uuid.New()}); err == nil {
		t.Fatal("a technical failure was swallowed")
	}
}

// The event is registered, so a consumer on this release never drops it as unknown.
func TestInboundDeferralHasAHandler(t *testing.T) {
	s := &JobsService{}
	s.InitEvents()
	if _, ok := s.eventHandlers[models.JobEventTypeInboundDeferral]; !ok {
		t.Fatal("INBOUND_DEFERRAL has no consumer handler")
	}
}
