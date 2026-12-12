package jobs

import (
	"context"

	"github.com/rs/zerolog/log"
	"github.com/warmbly/warmbly/internal/models"
)

// HandleInboundDeferral notes a delay notice on the send it is about. It never acts on the address: a technical
// failure is returned so the bus redelivers it, and anything that cannot be attributed is acknowledged.
func (s *JobsService) HandleInboundDeferral(ctx context.Context, e *models.JobEventInboundDeferral) error {
	if s.AdvancedService == nil {
		return nil
	}
	if xerr := s.AdvancedService.RecordInboundDeferral(ctx, e.EmailID, e.OriginalMessageID, e.FailedRecipient, e.Reason, e.NoticeID); xerr != nil {
		log.Warn().
			Str("email_id", e.EmailID.String()).
			Str("original_message_id", e.OriginalMessageID).
			Str("error", xerr.Message).
			Msg("Failed to record inbound deferral; leaving it for redelivery")
		return xerr
	}
	return nil
}
