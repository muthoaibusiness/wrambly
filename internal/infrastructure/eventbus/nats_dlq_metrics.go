package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog/log"
	"github.com/warmbly/warmbly/internal/models"
)

// dlqSweepInterval is how often a dead-lettering process looks for dead letters close to expiring.
var dlqSweepInterval = 10 * time.Minute

// dlqExpiryShare is the fraction of the retention after which an unreplayed dead letter counts as expiring.
const dlqExpiryShare = 0.75

const dlqScope = "dead_letter_queue"

// DeadLetterDiagnostics reports the dead-letter queue to instance monitoring. It is optional, like Diagnostics.
type DeadLetterDiagnostics interface {
	DeadLetterDiagnose(context.Context, time.Time) models.MonitoringSource
}

// DeadLetterStats counts the DLQ stream's records and the ones marked replayed.
type DeadLetterStats struct {
	Stored   uint64
	Replayed int
}

// DeadLetterStats reads the DLQ depth. A queue that does not exist yet reads as empty.
func (b *NATSBus) DeadLetterStats(ctx context.Context) (DeadLetterStats, error) {
	var out DeadLetterStats
	h, err := b.dlqLookup(ctx)
	if err != nil || h == nil {
		return out, err
	}
	info, err := h.stream.Info(ctx)
	if err != nil {
		return out, err
	}
	out.Stored = info.State.Msgs
	keys, err := h.state.Keys(ctx)
	if err != nil && !errors.Is(err, jetstream.ErrNoKeysFound) {
		return out, err
	}
	for _, k := range keys {
		if !strings.HasPrefix(k, "dl.") {
			continue
		}
		e, gerr := h.state.Get(ctx, k)
		if gerr != nil {
			continue
		}
		var r replayRecord
		if json.Unmarshal(e.Value(), &r) == nil && r.State == replayStateReplayed {
			out.Replayed++
		}
	}
	return out, nil
}

// dlqExpiry counts unreplayed dead letters past dlqExpiryShare of the retention and reports the oldest record's age.
// Records are stored in time order, so the walk stops at the first one that is young enough.
func (b *NATSBus) dlqExpiry(ctx context.Context, h *dlqHandles, now time.Time) (expiring int, oldest time.Duration, err error) {
	info, err := h.stream.Info(ctx)
	if err != nil {
		return 0, 0, err
	}
	if info.State.Msgs == 0 {
		return 0, 0, nil
	}
	if !info.State.FirstTime.IsZero() {
		oldest = now.Sub(info.State.FirstTime)
	}
	if h.maxAge <= 0 {
		return 0, oldest, nil
	}
	cutoff := now.Add(-time.Duration(float64(h.maxAge) * dlqExpiryShare))
	for seq, n := info.State.FirstSeq, 0; seq <= info.State.LastSeq && n < replayScanCap; seq, n = seq+1, n+1 {
		raw, gerr := h.stream.GetMsg(ctx, seq)
		if errors.Is(gerr, jetstream.ErrMsgNotFound) {
			continue
		}
		if gerr != nil {
			return expiring, oldest, gerr
		}
		if raw.Time.After(cutoff) {
			break
		}
		if h.state != nil {
			if e, kerr := h.state.Get(ctx, stateKey(raw.Header.Get(hdrDLQID))); kerr == nil {
				var r replayRecord
				if json.Unmarshal(e.Value(), &r) == nil && r.State == replayStateReplayed {
					continue
				}
			}
		}
		expiring++
	}
	return expiring, oldest, nil
}

// sweepLoop runs in every process that dead-letters. Expiry itself is silent in the broker, so this is what makes it
// visible: dead letters nearing it are logged and counted, and so are this process's counters.
func (b *NATSBus) sweepLoop() {
	t := time.NewTicker(dlqSweepInterval)
	defer t.Stop()
	for range t.C {
		b.mu.Lock()
		closed := b.closed
		b.mu.Unlock()
		if closed {
			return
		}
		b.sweepDeadLetters(context.Background())
	}
}

func (b *NATSBus) sweepDeadLetters(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	h, err := b.dlqLookup(ctx)
	if err != nil || h == nil {
		if err != nil {
			log.Warn().Err(err).Msg("dead-letter sweep could not read the queue")
		}
		return
	}
	expiring, oldest, err := b.dlqExpiry(ctx, h, time.Now())
	if err != nil {
		log.Warn().Err(err).Msg("dead-letter sweep could not read the queue")
		return
	}
	dlqExpiring.Store(int64(expiring))
	if expiring > 0 {
		log.Warn().Int("expiring", expiring).Dur("oldest", oldest).Dur("retention", h.maxAge).
			Msg("dead letters are close to expiring and will be lost unless replayed or discarded on purpose")
	}
	if c := DeadLetterMetrics(); c.Published+c.PublishFailures+c.Retried+c.Adopted+c.Refused+c.Replayed > 0 {
		log.Info().Uint64("published", c.Published).Uint64("publish_failures", c.PublishFailures).Uint64("retried", c.Retried).
			Uint64("adopted", c.Adopted).Uint64("exhausted_without_dlq", c.ExhaustedWithoutDLQ).Uint64("replayed", c.Replayed).
			Uint64("replay_failures", c.ReplayFailures).Uint64("refused", c.Refused).Msg("dead-letter counters (this process)")
	}
}

func dlqMetric(at time.Time, id, title, unit, note string, n int64, cond models.MonitoringCondition, severity string) models.MonitoringMetric {
	m := diagnosticMetric(DiagnosticScope{ID: dlqScope}, at, id, unit, note, n)
	m.Title, m.Condition, m.Severity = title, cond, severity
	return m
}

// DeadLetterDiagnose reports the queue from broker state, so every process sees the same numbers: how many dead
// letters wait, how old the oldest is, how many are near expiry, how often replay failed or was refused, how many
// messages could not be parked, and the retries and unacknowledged messages of each dead-lettering consumer.
func (b *NATSBus) DeadLetterDiagnose(ctx context.Context, at time.Time) models.MonitoringSource {
	out := models.MonitoringSource{Metrics: []models.MonitoringMetric{}}
	scope := DiagnosticScope{ID: dlqScope}
	if b == nil || b.js == nil || b.nc == nil || !b.nc.IsConnected() {
		out.Metrics = append(out.Metrics, diagnosticUnavailable(scope, at, "dependency_missing"))
		diagnosticCoverage(&out, 0, 1)
		return out
	}
	h, err := b.dlqLookup(ctx)
	if err != nil {
		out.Metrics = append(out.Metrics, diagnosticUnavailable(scope, at, natsDiagnosticReason(err)))
		diagnosticCoverage(&out, 0, 1)
		return out
	}
	var stored int64
	var oldest time.Duration
	var expiring int
	if h != nil {
		info, ierr := h.stream.Info(ctx)
		if ierr != nil {
			out.Metrics = append(out.Metrics, diagnosticUnavailable(scope, at, natsDiagnosticReason(ierr)))
			diagnosticCoverage(&out, 0, 1)
			return out
		}
		stored = int64(info.State.Msgs)
		if expiring, oldest, err = b.dlqExpiry(ctx, h, at); err != nil {
			out.Metrics = append(out.Metrics, diagnosticUnavailable(scope, at, natsDiagnosticReason(err)))
			diagnosticCoverage(&out, 0, 1)
			return out
		}
	}
	attention := func(n int64) models.MonitoringCondition {
		if n > 0 {
			return models.MonitoringBacklog
		}
		return models.MonitoringHealthy
	}
	audit := map[string]uint64{}
	if h != nil && h.audit != nil {
		if info, aerr := h.audit.Info(ctx, jetstream.WithSubjectFilter(b.auditSubjectPrefix()+".>")); aerr == nil {
			for subject, n := range info.State.Subjects {
				audit[subject[strings.LastIndex(subject, ".")+1:]] = n
			}
		}
	}
	out.Metrics = append(out.Metrics,
		dlqMetric(at, "dead_letters", "Dead letters waiting", "messages", "Messages parked after every retry failed, not yet replayed or expired.", stored, attention(stored), "warning"),
		dlqMetric(at, "dead_letters_oldest_age", "Oldest dead letter", "seconds", "Age of the oldest record in the dead-letter queue.", int64(oldest.Seconds()), models.MonitoringUnknown, "info"),
		dlqMetric(at, "dead_letters_expiring", "Dead letters near expiry", "messages", "Unreplayed records past 75 percent of the retention, which the broker removes without notice.", int64(expiring), attention(int64(expiring)), "warning"),
		dlqMetric(at, "dead_letter_replay_failed", "Failed replays", "events", "Replay publishes the broker refused, from the append-only replay audit.", int64(audit[auditReplayFailed]), attention(int64(audit[auditReplayFailed])), "warning"),
		dlqMetric(at, "dead_letter_replay_refused", "Refused replays", "events", "Records replay declined because they did not verify against the source stream, from the audit.", int64(audit[auditRefused]), models.MonitoringUnknown, "info"),
		dlqMetric(at, "dead_letter_exhausted", "Messages that could not be parked", "events", "Messages that used every delivery and could not be stored as dead letters, from the audit.", int64(audit[auditExhaustedLost]), attention(int64(audit[auditExhaustedLost])), "critical"),
	)

	measured := int64(1)
	if h != nil && h.state != nil {
		keys, kerr := h.state.Keys(ctx)
		if kerr != nil && !errors.Is(kerr, jetstream.ErrNoKeysFound) {
			log.Debug().Err(kerr).Msg("dead-letter consumers not listed")
		}
		for _, k := range keys {
			if !strings.HasPrefix(k, "reg.") {
				continue
			}
			durable := strings.TrimPrefix(k, "reg.")
			c, cerr := b.js.Consumer(ctx, b.stream, durable)
			if cerr != nil {
				out.Metrics = append(out.Metrics, diagnosticUnavailable(DiagnosticScope{ID: durable}, at, natsDiagnosticReason(cerr)))
				continue
			}
			ci, cerr := c.Info(ctx)
			if cerr != nil || ci == nil || ci.NumAckPending < 0 || ci.NumRedelivered < 0 {
				out.Metrics = append(out.Metrics, diagnosticUnavailable(DiagnosticScope{ID: durable}, at, "collection_failed"))
				continue
			}
			s := DiagnosticScope{ID: durable}
			redelivered := diagnosticMetric(s, at, "dead_letter_consumer_redelivered", "messages", "Messages this dead-lettering consumer is retrying now.", int64(ci.NumRedelivered))
			pending := diagnosticMetric(s, at, "dead_letter_consumer_ack_pending", "messages", "Delivered messages waiting for acknowledgement, including those delayed for retry.", int64(ci.NumAckPending))
			out.Metrics = append(out.Metrics, redelivered, pending)
		}
	}
	diagnosticCoverage(&out, measured, 1)
	out.Availability = models.MonitoringFresh
	return out
}
