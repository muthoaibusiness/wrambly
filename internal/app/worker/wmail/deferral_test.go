package wmail

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/warmbly/warmbly/internal/models"
)

const delayNotice = `This is a delay notice. Delivery is delayed and the server will keep trying.

Final-Recipient: rfc822; busy@example.com
Action: delayed
Status: 4.4.1
Diagnostic-Code: smtp; 421 4.4.1 connection timed out

--- Original message headers ---
Message-ID: <camp-xyz-999@yourdomain.com>
Subject: Quick question
`

func delayMessage() *models.EmailMessageData {
	return &models.EmailMessageData{
		From:      []string{"Mail Delivery Subsystem <mailer-daemon@googlemail.com>"},
		Subject:   "Delivery Status Notification (Delay)",
		BodyPlain: delayNotice,
		MessageID: "<notice-1@googlemail.com>",
		Date:      time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC),
	}
}

func deferralWorker() *WMail {
	w := &WMail{}
	w.UserID, w.ID = uuid.New(), uuid.New()
	return w
}

func TestDeferralIsOffUnlessTheFlagIsSet(t *testing.T) {
	t.Setenv("NDR_DEFERRAL_EVENTS", "")
	if deferralWorker().deferralReport(delayMessage()) != nil {
		t.Fatal("a delay notice was reported with the flag off")
	}
}

func TestDelayNoticeBecomesADeferral(t *testing.T) {
	t.Setenv("NDR_DEFERRAL_EVENTS", "true")
	w := deferralWorker()
	got := w.deferralReport(delayMessage())
	if got == nil {
		t.Fatal("a delay notice was not reported")
	}
	if got.OriginalMessageID != "camp-xyz-999@yourdomain.com" || got.NoticeID != "notice-1@googlemail.com" ||
		got.FailedRecipient != "busy@example.com" || got.EmailID != w.ID || got.UserID != w.UserID {
		t.Fatalf("unexpected event %+v", got)
	}
	if !strings.Contains(got.Reason, "4.4.1") {
		t.Fatalf("reason %q lost the status", got.Reason)
	}
}

// A notice with no Message-ID of its own is still told apart from the next one by status and date.
func TestDeferralNoticeIDFallsBackToStatusAndDate(t *testing.T) {
	t.Setenv("NDR_DEFERRAL_EVENTS", "true")
	m := delayMessage()
	m.MessageID = ""
	got := deferralWorker().deferralReport(m)
	if got == nil || got.NoticeID != "4.4.1@2026-12-12T09:00:00Z" {
		t.Fatalf("got %+v", got)
	}
}

// Only a delay is a deferral: a permanent failure stays the bounce path's, and ordinary mail is nothing.
func TestOnlyADelayNoticeIsADeferral(t *testing.T) {
	t.Setenv("NDR_DEFERRAL_EVENTS", "true")
	permanent := delayMessage()
	permanent.Subject = "Delivery Status Notification (Failure)"
	permanent.BodyPlain = strings.NewReplacer("Action: delayed", "Action: failed", "Status: 4.4.1", "Status: 5.1.1", "421 4.4.1", "550 5.1.1", "Delivery is delayed and the server will keep trying.", "Address not found.").Replace(delayNotice)
	ordinary := &models.EmailMessageData{From: []string{"Ann <ann@prospect.test>"}, Subject: "Re: Quick question", BodyPlain: "Sorry, travelling, I will reply later. Message-ID: <camp-xyz-999@yourdomain.com>"}
	autoReply := &models.EmailMessageData{From: []string{"Ann <ann@prospect.test>"}, Subject: "Out of office (temporarily away)", BodyPlain: "I am temporarily away."}
	noOriginal := delayMessage()
	noOriginal.BodyPlain = strings.Replace(delayNotice, "Message-ID: <camp-xyz-999@yourdomain.com>", "", 1)
	for name, m := range map[string]*models.EmailMessageData{"permanent": permanent, "ordinary": ordinary, "auto reply": autoReply, "no original id": noOriginal} {
		if got := deferralWorker().deferralReport(m); got != nil {
			t.Errorf("%s was reported as a deferral: %+v", name, got)
		}
	}
}

// A delay notice that quotes the original through In-Reply-To resolves without the body's headers.
func TestDeferralFallsBackToInReplyTo(t *testing.T) {
	t.Setenv("NDR_DEFERRAL_EVENTS", "true")
	m := delayMessage()
	m.BodyPlain = strings.Replace(delayNotice, "Message-ID: <camp-xyz-999@yourdomain.com>", "", 1)
	m.InReplyTo = []string{"<camp-xyz-999@yourdomain.com>"}
	got := deferralWorker().deferralReport(m)
	if got == nil || got.OriginalMessageID != "camp-xyz-999@yourdomain.com" {
		t.Fatalf("got %+v", got)
	}
}
