package advanced

import (
	"context"
	"strings"

	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
	"github.com/warmbly/warmbly/internal/errx"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/pkg/mailhdr"
	"github.com/warmbly/warmbly/internal/repository"
)

// RecordInboundBounce turns a permanent NDR the worker parsed into a bounce
// deliverability event. The worker only emits permanent (5.x.x) bounces with an
// original Message-ID, so this resolves that id to the campaign send and routes
// it through IngestDeliverabilityEvent (suppression + campaign progress +
// breaker), keyed idempotently so re-delivered NDRs don't double-count.
func (s *service) RecordInboundBounce(ctx context.Context, emailAccountID uuid.UUID, originalMessageID, failedRecipient, reason string) *errx.Error {
	originalMessageID = strings.Trim(strings.TrimSpace(originalMessageID), "<>")
	if originalMessageID == "" {
		return nil
	}

	task, err := s.taskRepo.GetTaskByMessageID(ctx, originalMessageID)
	if err != nil {
		// A technical lookup failure (DB down, statement timeout, connection
		// reset) is not evidence the id is unknown. Surface it so the event is
		// redelivered rather than silently dropping an attributable bounce.
		return errx.New(errx.Internal, "resolve bounce task by message id: "+err.Error())
	}
	if task == nil {
		// Genuinely unknown message id (a non-Warmbly send, or already pruned) —
		// nothing to attribute the bounce to.
		return nil
	}

	// A warmup send's NDR is warmup's business and nobody else's. Warmup tasks
	// carry a message_id exactly like campaign tasks, so this used to resolve
	// and then suppress a POOL PARTNER'S address in the customer's suppression
	// list and record the bounce against their deliverability, where it fed the
	// breaker. Warmup bounce rate is already a band in the warmup health model.
	if task.TaskType == models.TaskTypeWarmup {
		return nil
	}

	if ambiguous, xerr := s.messageIDAmbiguous(ctx, "bounce", emailAccountID, originalMessageID); xerr != nil || ambiguous {
		return xerr
	}

	account, aerr := s.reportAccount(ctx, "bounce", emailAccountID, task)
	if account == nil {
		// A refused or unattributable report, or a technical failure to redeliver.
		return aerr
	}

	req := &models.IngestDeliverabilityEventRequest{
		EventType:      models.DeliverabilityEventBounce,
		Provider:       "inbound_ndr",
		TaskID:         &task.ID,
		RecipientEmail: failedRecipient,
		Reason:         reason,
		// Same NDR re-synced (delta re-runs, reconnects) must not double-count.
		IdempotencyKey: "ndr:" + originalMessageID,
	}

	ct, cerr := s.taskRepo.GetCampaignTask(ctx, task.ID)
	if cerr != nil {
		// Technical failure resolving the campaign send (not a non-campaign
		// task, which reads back nil,nil). Keep the NDR recoverable rather than
		// ingesting it half-attributed.
		return errx.New(errx.Internal, "resolve campaign task for bounce: "+cerr.Error())
	}
	// A report is unauthenticated mail, so the address it names is never a
	// suppression target on its own: only the contact this send went to, or a
	// recorded copy recipient of it, can be suppressed.
	req.SuppressionBlocked = true
	if ct != nil {
		req.CampaignID = ct.CampaignID
		req.ContactID = ct.ContactID
		if ct.ContactID != nil {
			contact, conErr := s.contactRepo.GetByID(ctx, *ct.ContactID)
			switch {
			case conErr != nil && conErr.Code != errx.NotFound:
				// Technical read failure; the contact may well exist.
				return conErr
			case conErr == nil && contact != nil:
				target := resolveBounceTarget(req.RecipientEmail, contact.Email, *ct.ContactID, func(address string) (*uuid.UUID, bool) {
					if ct.CampaignID == nil {
						return ct.ContactID, false
					}
					return s.copyBounceOwner(ctx, *ct.CampaignID, *ct.ContactID, address)
				})
				req.RecipientEmail, req.ContactID, req.SuppressionBlocked = target.email, target.contactID, target.blocked
				req.IdempotencyKey += target.keySuffix
			}
		}
	}

	if req.RecipientEmail == "" {
		// IngestDeliverabilityEvent requires a recipient; without one we can't
		// suppress or record. Give up rather than guess.
		return nil
	}

	return s.IngestDeliverabilityEvent(ctx, *account.OrganizationID, req)
}

// RecordInboundComplaint turns an abuse feedback report the worker parsed into
// a complaint deliverability event, resolved against the original send. Keyed
// idempotently so a re-synced report cannot double-count.
func (s *service) RecordInboundComplaint(ctx context.Context, emailAccountID uuid.UUID, originalMessageID, complainedRecipient, provider string) *errx.Error {
	originalMessageID = strings.Trim(strings.TrimSpace(originalMessageID), "<>")
	if originalMessageID == "" {
		return nil
	}

	task, err := s.taskRepo.GetTaskByMessageID(ctx, originalMessageID)
	if err != nil {
		// Technical lookup failure, not evidence the id is unknown; keep the
		// report recoverable instead of dropping an attributable complaint.
		return errx.New(errx.Internal, "resolve complaint task by message id: "+err.Error())
	}
	if task == nil {
		// A non-Warmbly send, or already pruned.
		return nil
	}
	// Warmup never reaches the customer's deliverability record. The campaign
	// task below would refuse it anyway; refusing it here says so once.
	if task.TaskType == models.TaskTypeWarmup {
		return nil
	}
	if ambiguous, xerr := s.messageIDAmbiguous(ctx, "complaint", emailAccountID, originalMessageID); xerr != nil || ambiguous {
		return xerr
	}

	account, aerr := s.reportAccount(ctx, "complaint", emailAccountID, task)
	if account == nil {
		return aerr
	}

	if provider == "" {
		provider = "inbound_fbl"
	}
	req := &models.IngestDeliverabilityEventRequest{
		EventType:      models.DeliverabilityEventComplaint,
		Provider:       provider,
		TaskID:         &task.ID,
		Reason:         "recipient reported the message as spam",
		IdempotencyKey: "fbl:" + originalMessageID,
	}

	// Who gets suppressed comes from the RESOLVED SEND, never from the report.
	// A report is unauthenticated mail that anyone able to reach this mailbox
	// could forge; honouring the address it names would let a forger suppress
	// a contact that send never went to. Bounded this way, the worst a forged
	// report can do is suppress the one contact who actually received it,
	// which is the same person a genuine complaint would suppress.
	ct, cerr := s.taskRepo.GetCampaignTask(ctx, task.ID)
	if cerr != nil {
		// Technical failure resolving the send; keep the report recoverable.
		return errx.New(errx.Internal, "resolve campaign task for complaint: "+cerr.Error())
	}
	if ct == nil || ct.ContactID == nil {
		// No campaign send to attribute the report to.
		return nil
	}
	req.CampaignID = ct.CampaignID
	req.ContactID = ct.ContactID

	contact, conErr := s.contactRepo.GetByID(ctx, *ct.ContactID)
	if conErr != nil && conErr.Code != errx.NotFound {
		// Technical read failure; the contact may well exist.
		return conErr
	}
	if contact == nil || contact.Email == "" {
		// Contact pruned or without an address; nothing to suppress against.
		return nil
	}
	req.RecipientEmail = contact.Email

	// When the provider did disclose an address, it must be the one we sent to.
	// A mismatch means the report is not about this send.
	if complainedRecipient != "" && !strings.EqualFold(strings.TrimSpace(complainedRecipient), contact.Email) {
		return nil
	}

	return s.IngestDeliverabilityEvent(ctx, *account.OrganizationID, req)
}

// copyBounceOwner tells a bounced copy apart from the lead. A contact copied on
// the lead is marked bounced there and owns the event; an address from the
// campaign's own CC or BCC owns it with no contact. Any other address (a
// forward, an alias) stays the lead's, as before.
func (s *service) copyBounceOwner(ctx context.Context, campaignID, leadID uuid.UUID, address string) (*uuid.UUID, bool) {
	bare := mailhdr.Bare(address)
	if s.campaignProgressRepo != nil {
		if id, err := s.campaignProgressRepo.MarkLeadCCBounced(ctx, campaignID, leadID, bare); err == nil && id != nil {
			return id, true
		}
	}
	if campaign, err := s.campaignRepo.GetByID(ctx, campaignID); err == nil && campaign != nil {
		for _, list := range [][]string{campaign.CC, campaign.BCC} {
			for _, a := range list {
				if strings.EqualFold(mailhdr.Bare(a), bare) {
					return nil, true
				}
			}
		}
	}
	return &leadID, false
}

// bounceTarget is whose address a bounce is recorded against.
type bounceTarget struct {
	email     string
	contactID *uuid.UUID
	keySuffix string
	// blocked records the event without suppressing anybody.
	blocked bool
}

// resolveBounceTarget decides which address a bounce may act on. The report's failed recipient is only believed when it
// is the contact the send went to or a recorded copy recipient of it; any other address, a forwarding hop or a forgery,
// is recorded against the contact without suppressing anyone.
func resolveBounceTarget(reported, contactEmail string, lead uuid.UUID, copyOwner func(address string) (*uuid.UUID, bool)) bounceTarget {
	contactEmail = strings.TrimSpace(contactEmail)
	if contactEmail == "" {
		return bounceTarget{email: strings.TrimSpace(reported), blocked: true}
	}
	bare := mailhdr.Bare(reported)
	if bare == "" || strings.EqualFold(bare, contactEmail) {
		return bounceTarget{email: contactEmail, contactID: &lead}
	}
	if owner, isCopy := copyOwner(reported); isCopy {
		// A copy bounced, not the lead: the lead keeps its sequence, and the copy's own NDR is its own event.
		return bounceTarget{email: reported, contactID: owner, keySuffix: ":" + strings.ToLower(bare)}
	}
	return bounceTarget{email: contactEmail, contactID: &lead, blocked: true}
}

// messageIDAmbiguous refuses attribution by a Message-ID that tasks of more than one mailbox carry. A lookup failure
// is returned so the report is redelivered rather than attributed on a guess.
func (s *service) messageIDAmbiguous(ctx context.Context, kind string, accountID uuid.UUID, messageID string) (bool, *errx.Error) {
	spans, err := s.taskRepo.MessageIDSpansAccounts(ctx, messageID)
	if err != nil {
		return false, errx.New(errx.Internal, "check message id uniqueness: "+err.Error())
	}
	if spans {
		log.Warn().Str("report", kind).Str("email_account_id", accountID.String()).Str("message_id", messageID).
			Msg("report names a Message-ID carried by more than one mailbox; not attributed")
	}
	return spans, nil
}

// reportAccount resolves the mailbox a report is filed under. A report that reached a mailbox other than the one that
// sent the mail is accepted only when both mailboxes belong to one organization. A nil account with a nil error is a
// refusal or an unattributable report that a retry cannot change; a technical failure is returned so the report is redelivered.
func (s *service) reportAccount(ctx context.Context, kind string, receivedBy uuid.UUID, task *repository.Task) (*models.Email, *errx.Error) {
	account, aerr := s.emailRepo.GetByID(ctx, receivedBy)
	if aerr != nil && aerr.Code != errx.NotFound {
		return nil, aerr
	}
	if account == nil || account.OrganizationID == nil {
		countReportOutcome(kind, reportReceiverGone, receivedBy)
		return nil, nil
	}
	if task.EmailAccountID == receivedBy {
		return account, nil
	}
	sender, serr := s.emailRepo.GetByID(ctx, task.EmailAccountID)
	if serr != nil && serr.Code != errx.NotFound {
		return nil, serr
	}
	switch {
	case sender == nil || sender.OrganizationID == nil:
		countReportOutcome(kind, reportSenderGone, receivedBy)
		return nil, nil
	case *sender.OrganizationID != *account.OrganizationID:
		countReportOutcome(kind, reportCrossOrganization, receivedBy)
		return nil, nil
	}
	countReportOutcome(kind, reportCrossMailbox, receivedBy)
	return account, nil
}

// RecordInboundDeferral records a delay notice the worker parsed as a deferral event on the send it is about, so
// the contact's activity can say the mail is delayed rather than say nothing. It resolves the send, the mailbox
// and the organization exactly as a bounce does, then writes one row and stops: no suppression, no campaign
// progress, no breaker, no warmup health, no webhook. A later permanent bounce for the same send is a separate
// event and supersedes it on read. The key names the notice, so a re-synced notice is one row and a second notice
// from the server's next retry is another.
func (s *service) RecordInboundDeferral(ctx context.Context, emailAccountID uuid.UUID, originalMessageID, failedRecipient, reason, noticeID string) *errx.Error {
	originalMessageID = strings.Trim(strings.TrimSpace(originalMessageID), "<>")
	noticeID = strings.TrimSpace(noticeID)
	if originalMessageID == "" || noticeID == "" {
		return nil
	}
	task, err := s.taskRepo.GetTaskByMessageID(ctx, originalMessageID)
	if err != nil {
		return errx.New(errx.Internal, "resolve deferral task by message id: "+err.Error())
	}
	if task == nil || task.TaskType == models.TaskTypeWarmup {
		return nil
	}
	if ambiguous, xerr := s.messageIDAmbiguous(ctx, "deferral", emailAccountID, originalMessageID); xerr != nil || ambiguous {
		return xerr
	}
	account, aerr := s.reportAccount(ctx, "deferral", emailAccountID, task)
	if account == nil {
		return aerr
	}
	ct, cerr := s.taskRepo.GetCampaignTask(ctx, task.ID)
	if cerr != nil {
		return errx.New(errx.Internal, "resolve campaign task for deferral: "+cerr.Error())
	}
	if ct == nil {
		return nil // not a campaign send: there is no contact whose activity could carry it
	}
	req := &models.IngestDeliverabilityEventRequest{
		EventType:      models.DeliverabilityEventDeferral,
		Provider:       "inbound_ndr",
		TaskID:         &task.ID,
		CampaignID:     ct.CampaignID,
		ContactID:      ct.ContactID,
		RecipientEmail: failedRecipient,
		Reason:         reason,
		IdempotencyKey: "ndr-defer:" + originalMessageID + ":" + noticeID,
	}
	// A notice is unauthenticated mail: the address it names is shown only when it is the contact's own.
	if ct.ContactID != nil {
		contact, conErr := s.contactRepo.GetByID(ctx, *ct.ContactID)
		switch {
		case conErr != nil && conErr.Code != errx.NotFound:
			return conErr
		case conErr == nil && contact != nil:
			req.RecipientEmail = contact.Email
		}
	}
	if req.RecipientEmail == "" {
		return nil
	}
	// A task, campaign or contact outside the mailbox's organization is refused, never stored.
	if xerr := s.verifyEventOwnership(ctx, *account.OrganizationID, req); xerr != nil {
		if xerr.Code == errx.NotFound {
			countReportOutcome("deferral", reportCrossOrganization, emailAccountID)
			return nil
		}
		return xerr
	}
	if cerr := s.repo.CreateDeliverabilityEvent(ctx, &models.DeliverabilityEvent{
		OrganizationID: *account.OrganizationID,
		CampaignID:     req.CampaignID,
		TaskID:         req.TaskID,
		ContactID:      req.ContactID,
		EventType:      models.DeliverabilityEventDeferral,
		Provider:       req.Provider,
		RecipientEmail: req.RecipientEmail,
		Reason:         req.Reason,
		IdempotencyKey: req.IdempotencyKey,
	}); cerr != nil {
		return toErrx(cerr)
	}
	return nil
}
