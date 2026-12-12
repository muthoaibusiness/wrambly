package advanced

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog/log"

	"github.com/warmbly/warmbly/internal/repository"
)

// instantFireTimeout bounds one claimed fire, so a hung action cannot hold the hot path that raised the event.
// shortcut: a variable so a test can shorten it, not a setting; make it one if an operator needs it.
var instantFireTimeout = 60 * time.Second

var errFirePanic = errors.New("panic")

// fireOutcome collects what one claimed fire did, as classes only: never an error message or contact data.
type fireOutcome struct {
	mu                    sync.Mutex
	nodesRun, nodesFailed int
	stage, class          string
}

type fireOutcomeKey struct{}

func withFireOutcome(ctx context.Context, o *fireOutcome) context.Context {
	return context.WithValue(ctx, fireOutcomeKey{}, o)
}

func fireOutcomeFrom(ctx context.Context) *fireOutcome {
	o, _ := ctx.Value(fireOutcomeKey{}).(*fireOutcome)
	return o
}

func (o *fireOutcome) ran() {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.nodesRun++
	o.mu.Unlock()
}

// fail records a failure; the first one keeps its stage and class. node marks a failed action node.
func (o *fireOutcome) fail(stage string, err error, node bool) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if node {
		o.nodesFailed++
	}
	if o.stage == "" {
		o.stage, o.class = stage, errorClass(err)
	}
}

func (o *fireOutcome) result() repository.InstantFireResult {
	o.mu.Lock()
	defer o.mu.Unlock()
	return repository.InstantFireResult{Failed: o.stage != "", Stage: o.stage, Class: o.class, NodesRun: o.nodesRun, NodesFailed: o.nodesFailed}
}

func errorClass(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, errFirePanic):
		return "panic"
	}
	return "error"
}

// startFireRun marks the claimed fire running and returns the function that closes it. The ledger is an
// observation of the fire: a failed write is logged and never stops the fire.
func (s *service) startFireRun(ctx context.Context, campaignID, contactID, stepID uuid.UUID, eventKind string, out *fireOutcome) func() {
	if err := s.campaignProgressRepo.StartInstantFire(ctx, campaignID, contactID, stepID, eventKind); err != nil {
		log.Warn().Err(err).Str("campaign_id", campaignID.String()).Str("contact_id", contactID.String()).Str("event", eventKind).Msg("instant actions: could not mark the fire running")
	}
	return func() {
		// The fire's own context may be the thing that ended; the record of how it ended must not be.
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := s.campaignProgressRepo.FinishInstantFire(dctx, campaignID, contactID, stepID, eventKind, out.result()); err != nil {
			log.Warn().Err(err).Str("campaign_id", campaignID.String()).Str("contact_id", contactID.String()).Str("event", eventKind).Msg("instant actions: could not record how the fire ended; the reaper will close it")
		}
	}
}

// fireLost reports a claimed fire that stopped before or between nodes.
func fireLost(ctx context.Context, campaignID, contactID uuid.UUID, eventKind, stage string, err error) {
	instantFireLost(campaignID, contactID, eventKind, stage, err)
	fireOutcomeFrom(ctx).fail(stage, err, false)
}
