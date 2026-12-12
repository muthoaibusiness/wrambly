package jobs

import (
	"context"
	"time"

	"github.com/rs/zerolog/log"

	"github.com/warmbly/warmbly/internal/config"
	"github.com/warmbly/warmbly/internal/jobrun"
	"github.com/warmbly/warmbly/internal/observability/errs"
)

// instantFireReapBatch caps how many stuck fires one pass closes.
const instantFireReapBatch = 200

// StartInstantFireReaper closes instant fires a crashed process left accepted or running. It never retries one:
// an action may already have run, and running it twice is the worse failure.
func (s *JobsService) StartInstantFireReaper(ctx context.Context, interval time.Duration) {
	if s.CampaignProgressRepo == nil {
		return
	}
	jobrun.Loop(ctx, "instant_fire_reaper", interval, false, func(ctx context.Context) error {
		sweepCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		s.reapInstantFires(sweepCtx, time.Now())
		return nil
	})
}

func (s *JobsService) reapInstantFires(ctx context.Context, now time.Time) {
	cutoff := now.Add(-time.Duration(config.InstantFireLeaseMinutes) * time.Minute)
	closed, err := s.CampaignProgressRepo.FailStuckInstantFires(ctx, cutoff, instantFireReapBatch)
	if err != nil {
		log.Warn().Err(err).Msg("instant fire reaper: could not close stuck fires")
		return
	}
	for _, f := range closed {
		log.Error().Str("campaign_id", f.CampaignID.String()).Str("contact_id", f.ContactID.String()).Str("trigger", f.EventKind).
			Msg("instant actions: a claimed fire was interrupted and will not be retried")
		errs.CaptureMessage("instant actions: a claimed fire was interrupted",
			errs.Tag("trigger", f.EventKind), errs.Tag("stage", "interrupted"),
			errs.Extra("campaign_id", f.CampaignID.String()), errs.Extra("contact_id", f.ContactID.String()))
	}
}
