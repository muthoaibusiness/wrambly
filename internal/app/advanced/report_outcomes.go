package advanced

import (
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
)

// Outcomes of resolving which mailbox an inbound bounce or complaint belongs to, other than the ordinary same-mailbox case.
const (
	reportCrossMailbox      = "cross_mailbox_same_org"
	reportCrossOrganization = "refused_cross_organization"
	reportSenderGone        = "refused_sender_mailbox_gone"
	reportReceiverGone      = "refused_receiving_mailbox_gone"
)

var reportOutcomes sync.Map // "kind/outcome" -> *atomic.Int64

// countReportOutcome counts and logs one outcome; nothing taken from the report's own text is recorded.
func countReportOutcome(kind, outcome string, receivedBy uuid.UUID) {
	v, _ := reportOutcomes.LoadOrStore(kind+"/"+outcome, new(atomic.Int64))
	n := v.(*atomic.Int64).Add(1)
	ev := log.Warn()
	if outcome == reportCrossMailbox {
		ev = log.Info()
	}
	ev.Str("report", kind).Str("outcome", outcome).Str("email_account_id", receivedBy.String()).Int64("count", n).Msg("inbound report mailbox resolution")
}

// ReportOutcomeCount is how many times kind ("bounce" or "complaint") had outcome since the process started.
func ReportOutcomeCount(kind, outcome string) int64 {
	if v, ok := reportOutcomes.Load(kind + "/" + outcome); ok {
		return v.(*atomic.Int64).Load()
	}
	return 0
}
