package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog/log"
)

// natsMaxDeliver is the redelivery ceiling every durable is created with.
const natsMaxDeliver = 10

// defaultDeadLetterAttempts leaves two spare deliveries under natsMaxDeliver, so a crash
// between the failing attempt and the DLQ publish is redelivered and published again.
const defaultDeadLetterAttempts = 8

const (
	// dlqFallbackMaxAge is the source stream's own default, used when its configuration cannot be read.
	dlqFallbackMaxAge = 7 * 24 * time.Hour
	// dlqDuplicateWindow only collapses fast duplicate publishes; permanent idempotency is the replay state.
	dlqDuplicateWindow = 24 * time.Hour
	dlqErrorRunes      = 300
	// auditRetention is how long replay audit entries are kept. The stream refuses deletes and purges.
	auditRetention = 365 * 24 * time.Hour
	// grantBucketTTL removes grants after they can no longer be used (a grant lives at most 24 hours).
	grantBucketTTL = 48 * time.Hour
	replayHistory  = 16
)

// Headers a dead letter carries. The payload is the original, untouched.
const (
	hdrDLQID         = "Warmbly-DLQ-Id"
	hdrOriginStream  = "Warmbly-Origin-Stream"
	hdrOriginSeq     = "Warmbly-Origin-Seq"
	hdrOriginSubject = "Warmbly-Origin-Subject"
	hdrOriginCons    = "Warmbly-Origin-Consumer"
	hdrAttempts      = "Warmbly-DLQ-Attempts"
	hdrFailedAt      = "Warmbly-DLQ-Failed-At"
	hdrFailure       = "Warmbly-DLQ-Error"
	hdrEventID       = "Warmbly-Event-Id"
	hdrKey           = "Warmbly-Key"
	hdrReplayOf      = "Warmbly-Replay-Of"
	hdrReplayGen     = "Warmbly-Replay-Generation"
)

// retrySchedule is the Nak delay by delivery number for a dead-lettering subscription.
var retrySchedule = []time.Duration{time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute}

// exhaustRetryBase spaces the attempts to park a message the broker gave up redelivering.
var exhaustRetryBase = time.Second

// retryDelay is how long to wait before redelivering a message that failed on its nth delivery.
func retryDelay(delivered uint64) time.Duration {
	if delivered < 1 {
		delivered = 1
	}
	i := int(delivered) - 1
	if i >= len(retrySchedule) {
		i = len(retrySchedule) - 1
	}
	return retrySchedule[i]
}

// DeadLetterPolicy opts one subscription into dead-lettering.
type DeadLetterPolicy struct {
	// MaxAttempts is the delivery number at which a failing message is dead-lettered. Zero means 8.
	MaxAttempts int
}

type deadLetterKey struct{}

// WithDeadLetter makes a subscription opened with the returned context park a message in the DLQ
// stream after MaxAttempts failed deliveries, and space its retries by retrySchedule. On Kafka it
// parks the record in `<topic>.dlq` after MaxAttempts handler attempts, with broker confirmation before the offset is stored.
func WithDeadLetter(ctx context.Context, p DeadLetterPolicy) context.Context {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = defaultDeadLetterAttempts
	}
	if p.MaxAttempts >= natsMaxDeliver {
		p.MaxAttempts = natsMaxDeliver - 1
	}
	return context.WithValue(ctx, deadLetterKey{}, p)
}

func deadLetterPolicy(ctx context.Context) (DeadLetterPolicy, bool) {
	p, ok := ctx.Value(deadLetterKey{}).(DeadLetterPolicy)
	return p, ok
}

var (
	dlqPublished   atomic.Uint64
	dlqPublishFail atomic.Uint64
	dlqDuplicates  atomic.Uint64
	dlqExhausted   atomic.Uint64
	dlqReplayed    atomic.Uint64
	dlqReplayFail  atomic.Uint64
	dlqRetried     atomic.Uint64
	dlqAdopted     atomic.Uint64
	dlqRefused     atomic.Uint64
	dlqExpiring    atomic.Int64
)

// DeadLetterCounters is a process-local snapshot. The instance-wide numbers come from DeadLetterDiagnose.
type DeadLetterCounters struct {
	Published, PublishFailures, DuplicatePublishes, ExhaustedWithoutDLQ, Replayed, ReplayFailures uint64
	// Retried counts delayed redeliveries requested, Adopted messages parked after the broker stopped redelivering
	// them, Refused replays declined by verification, and Expiring the unreplayed dead letters near their expiry at
	// the last sweep.
	Retried, Adopted, Refused uint64
	Expiring                  int64
}

// DeadLetterMetrics snapshots this process's dead-letter counters.
func DeadLetterMetrics() DeadLetterCounters {
	return DeadLetterCounters{
		Published:           dlqPublished.Load(),
		PublishFailures:     dlqPublishFail.Load(),
		DuplicatePublishes:  dlqDuplicates.Load(),
		ExhaustedWithoutDLQ: dlqExhausted.Load(),
		Replayed:            dlqReplayed.Load(),
		ReplayFailures:      dlqReplayFail.Load(),
		Retried:             dlqRetried.Load(),
		Adopted:             dlqAdopted.Load(),
		Refused:             dlqRefused.Load(),
		Expiring:            dlqExpiring.Load(),
	}
}

func (b *NATSBus) dlqStreamName() string { return b.stream + "_DLQ" }
func (b *NATSBus) dlqSubjectPrefix() string {
	// A different first token from the source prefix, so the source stream's "<prefix>.>" never captures it.
	return b.prefix + "-dlq"
}
func (b *NATSBus) dlqBucket() string  { return b.stream + "_DLQ_STATE" }
func (b *NATSBus) authBucket() string { return b.stream + "_DLQ_AUTH" }
func (b *NATSBus) auditStreamName() string {
	return b.stream + "_DLQ_AUDIT"
}
func (b *NATSBus) auditSubjectPrefix() string { return b.prefix + "-dlq-audit" }

// dlqHandles are the broker objects the dead-letter queue lives in.
type dlqHandles struct {
	stream jetstream.Stream
	state  jetstream.KeyValue
	auth   jetstream.KeyValue
	audit  jetstream.Stream
	// maxAge is the dead-letter stream's retention, zero when unlimited.
	maxAge time.Duration
}

// sourceMaxAge is the retention of the source stream, which the dead-letter stream mirrors.
func (b *NATSBus) sourceMaxAge(ctx context.Context) time.Duration {
	if s, err := b.js.Stream(ctx, b.stream); err == nil {
		if info, err := s.Info(ctx); err == nil {
			return info.Config.MaxAge
		}
	}
	if b.maxAge > 0 {
		return b.maxAge
	}
	return dlqFallbackMaxAge
}

// dlq creates the dead-letter stream, its replay state, the grant bucket and the audit stream. It is idempotent and
// safe to call on every use. The dead-letter stream keeps records exactly as long as the source stream keeps messages.
func (b *NATSBus) dlq(ctx context.Context) (*dlqHandles, error) {
	b.dlqMu.Lock()
	defer b.dlqMu.Unlock()
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	maxAge := b.sourceMaxAge(cctx)
	stream, err := b.js.CreateOrUpdateStream(cctx, jetstream.StreamConfig{
		Name:      b.dlqStreamName(),
		Subjects:  []string{b.dlqSubjectPrefix() + ".>"},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		MaxAge:    maxAge,
		// A full DLQ refuses the publish, so the source message stays unterminated instead of a dead letter being dropped.
		Discard:    jetstream.DiscardNew,
		Duplicates: dlqDuplicateWindow,
		Replicas:   b.replicas,
	})
	if err != nil {
		return nil, fmt.Errorf("eventbus nats: ensure dead-letter stream: %w", err)
	}
	state, err := b.js.CreateOrUpdateKeyValue(cctx, jetstream.KeyValueConfig{
		Bucket:      b.dlqBucket(),
		Description: "Replay state of dead letters, one key per dead-letter id, and the dead-letter consumers in use.",
		History:     replayHistory,
		Storage:     jetstream.FileStorage,
		TTL:         maxAge * 3,
		Replicas:    b.replicas,
	})
	if err != nil {
		return nil, fmt.Errorf("eventbus nats: ensure dead-letter state bucket: %w", err)
	}
	auth, err := b.js.CreateOrUpdateKeyValue(cctx, jetstream.KeyValueConfig{
		Bucket:      b.authBucket(),
		Description: "Replay grants: who allowed which dead letters to be replayed, how many, until when.",
		History:     replayHistory,
		Storage:     jetstream.FileStorage,
		TTL:         grantBucketTTL,
		Replicas:    b.replicas,
	})
	if err != nil {
		return nil, fmt.Errorf("eventbus nats: ensure dead-letter grant bucket: %w", err)
	}
	audit, err := b.js.CreateOrUpdateStream(cctx, jetstream.StreamConfig{
		Name:      b.auditStreamName(),
		Subjects:  []string{b.auditSubjectPrefix() + ".>"},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		MaxAge:    auditRetention,
		// Append-only: an audit entry that cannot be written stops the action it records, and none can be removed.
		Discard:    jetstream.DiscardNew,
		DenyDelete: true,
		DenyPurge:  true,
		Replicas:   b.replicas,
	})
	if err != nil {
		return nil, fmt.Errorf("eventbus nats: ensure replay audit stream: %w", err)
	}
	return &dlqHandles{stream: stream, state: state, auth: auth, audit: audit, maxAge: maxAge}, nil
}

// ensureDLQ returns the dead-letter stream and its replay-state bucket, creating every dead-letter object first.
func (b *NATSBus) ensureDLQ(ctx context.Context) (jetstream.Stream, jetstream.KeyValue, error) {
	h, err := b.dlq(ctx)
	if err != nil {
		return nil, nil, err
	}
	return h.stream, h.state, nil
}

// dlqLookup finds the dead-letter objects without creating them; nil means none exist yet.
func (b *NATSBus) dlqLookup(ctx context.Context) (*dlqHandles, error) {
	stream, err := b.js.Stream(ctx, b.dlqStreamName())
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return nil, err
	}
	h := &dlqHandles{stream: stream, maxAge: info.Config.MaxAge}
	if h.state, err = b.js.KeyValue(ctx, b.dlqBucket()); err != nil && !errors.Is(err, jetstream.ErrBucketNotFound) {
		return nil, err
	}
	if h.audit, err = b.js.Stream(ctx, b.auditStreamName()); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, err
	}
	return h, nil
}

// deadLetterID names one failed message: the stream, its sequence there, and the consumer that gave up on it.
func deadLetterID(stream string, seq uint64, consumer string) string {
	return fmt.Sprintf("%s:%d:%s", stream, seq, consumer)
}

// stateKey makes an id a legal KV key (':' is not one) and keeps replay records apart from the consumer registry.
func stateKey(id string) string { return "dl." + strings.ReplaceAll(id, ":", ".") }

func registryKey(durable string) string { return "reg." + durable }

func clipFailure(err error) string {
	return clipText(err.Error())
}

func clipText(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > dlqErrorRunes {
		s = string(r[:dlqErrorRunes])
	}
	return s
}

// errExhaustedBeforeHandler marks a message parked because its last delivery never reported back.
var errExhaustedBeforeHandler = errors.New("a previous delivery ended without an answer (the process stopped or timed out)")

// failDelivery runs after a handler error on a dead-lettering subscription. It reports true when the message was parked
// and terminated; false leaves the caller to Nak it.
func (b *NATSBus) failDelivery(ctx context.Context, m jetstream.Msg, durable string, p DeadLetterPolicy, handlerErr error) bool {
	meta, err := m.Metadata()
	if err != nil {
		return false
	}
	if int(meta.NumDelivered) < p.MaxAttempts {
		return false
	}
	return b.park(ctx, m, meta, durable, handlerErr)
}

// parkExhausted runs before the handler. A delivery beyond the attempt ceiling means an earlier delivery ended without
// the handler failing (the process died or timed out) or the dead letter could not be stored, so the message is parked
// instead of being run again. It reports true when the message was dealt with.
func (b *NATSBus) parkExhausted(ctx context.Context, m jetstream.Msg, durable string, p DeadLetterPolicy) bool {
	meta, err := m.Metadata()
	if err != nil || int(meta.NumDelivered) <= p.MaxAttempts {
		return false
	}
	if err := b.publishDeadLetter(ctx, m, meta, durable, errExhaustedBeforeHandler); err != nil {
		// Parking failed: run the handler as before; the broker's advisory is the last net.
		dlqPublishFail.Add(1)
		log.Error().Err(err).Str("consumer", durable).Uint64("stream_seq", meta.Sequence.Stream).Int("attempt", int(meta.NumDelivered)).
			Msg("dead letter not stored before the final deliveries; the handler runs again")
		return false
	}
	if err := m.TermWithReason("dead-lettered"); err != nil {
		log.Warn().Err(err).Str("consumer", durable).Uint64("stream_seq", meta.Sequence.Stream).Msg("dead letter stored but the source message was not terminated")
		dlqRetried.Add(1)
		_ = m.NakWithDelay(retryDelay(meta.NumDelivered))
	}
	return true
}

// park stores the dead letter and terminates the source message, reporting whether it did both.
func (b *NATSBus) park(ctx context.Context, m jetstream.Msg, meta *jetstream.MsgMetadata, durable string, handlerErr error) bool {
	if err := b.publishDeadLetter(ctx, m, meta, durable, handlerErr); err != nil {
		dlqPublishFail.Add(1)
		log.Error().Err(err).Str("subject", m.Subject()).Str("consumer", durable).Uint64("stream_seq", meta.Sequence.Stream).
			Int("attempt", int(meta.NumDelivered)).Msg("dead letter not stored; the message stays on its stream")
		return false
	}
	if err := m.TermWithReason("dead-lettered"); err != nil {
		// The DLQ copy exists. An unterminated message is redelivered and published again under the same id.
		log.Warn().Err(err).Str("consumer", durable).Uint64("stream_seq", meta.Sequence.Stream).Msg("dead letter stored but the source message was not terminated")
		return false
	}
	return true
}

// deadLetterInput is everything a dead letter is built from, so a message in hand and one read back off the stream
// are parked the same way.
type deadLetterInput struct {
	stream   string
	seq      uint64
	subject  string
	data     []byte
	header   nats.Header
	durable  string
	attempts uint64
	failure  string
}

func (b *NATSBus) publishDeadLetter(ctx context.Context, m jetstream.Msg, meta *jetstream.MsgMetadata, durable string, handlerErr error) error {
	return b.storeDeadLetter(ctx, deadLetterInput{
		stream: meta.Stream, seq: meta.Sequence.Stream, subject: m.Subject(), data: m.Data(), header: m.Headers(),
		durable: durable, attempts: meta.NumDelivered, failure: clipFailure(handlerErr),
	})
}

func (b *NATSBus) storeDeadLetter(ctx context.Context, in deadLetterInput) error {
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if _, err := b.dlq(pctx); err != nil {
		return err
	}
	id := deadLetterID(in.stream, in.seq, in.durable)
	hdr := nats.Header{}
	hdr.Set(nats.MsgIdHdr, id)
	hdr.Set(hdrDLQID, id)
	hdr.Set(hdrOriginStream, in.stream)
	hdr.Set(hdrOriginSeq, strconv.FormatUint(in.seq, 10))
	hdr.Set(hdrOriginSubject, in.subject)
	hdr.Set(hdrOriginCons, in.durable)
	hdr.Set(hdrAttempts, strconv.FormatUint(in.attempts, 10))
	hdr.Set(hdrFailedAt, time.Now().UTC().Format(time.RFC3339))
	hdr.Set(hdrFailure, in.failure)
	for _, h := range []string{hdrEventID, hdrKey, hdrReplayGen} {
		if v := in.header.Get(h); v != "" {
			hdr.Set(h, v)
		}
	}
	ack, err := b.js.PublishMsg(pctx, &nats.Msg{Subject: b.dlqSubjectPrefix() + "." + in.durable, Data: in.data, Header: hdr})
	if err != nil {
		return fmt.Errorf("publish dead letter: %w", err)
	}
	if ack.Duplicate {
		dlqDuplicates.Add(1)
	} else {
		dlqPublished.Add(1)
	}
	log.Warn().Str("dlq_id", id).Str("consumer", in.durable).Int("attempts", int(in.attempts)).Bool("duplicate", ack.Duplicate).Msg("message dead-lettered")
	return nil
}

// registerDeadLetterConsumer records a dead-lettering subscription: the broker's max-deliveries advisory is only acted
// on for these consumers, and the instance monitoring reads the list to report their retries.
func (b *NATSBus) registerDeadLetterConsumer(ctx context.Context, durable string, subjects []string, p DeadLetterPolicy) {
	b.dlqRegMu.Lock()
	if b.dlqReg == nil {
		b.dlqReg = map[string]struct{}{}
	}
	b.dlqReg[durable] = struct{}{}
	b.dlqRegMu.Unlock()
	b.dlqWatchOnce.Do(b.startDeadLetterWatch)

	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	h, err := b.dlq(rctx)
	if err != nil {
		log.Warn().Err(err).Str("consumer", durable).Msg("dead-letter objects not ready; they are created on the first dead letter")
		return
	}
	value, _ := json.Marshal(map[string]any{"durable": durable, "subjects": subjects, "max_attempts": p.MaxAttempts, "since": time.Now().UTC()})
	if _, err := h.state.Put(rctx, registryKey(durable), value); err != nil {
		log.Warn().Err(err).Str("consumer", durable).Msg("dead-letter consumer not registered for monitoring")
	}
}

func (b *NATSBus) deadLetterConsumer(durable string) bool {
	b.dlqRegMu.Lock()
	defer b.dlqRegMu.Unlock()
	_, ok := b.dlqReg[durable]
	return ok
}

// maxDeliveriesAdvisory is the broker's notice that a message used every delivery without being acknowledged.
type maxDeliveriesAdvisory struct {
	Stream     string `json:"stream"`
	Consumer   string `json:"consumer"`
	StreamSeq  uint64 `json:"stream_seq"`
	Deliveries uint64 `json:"deliveries"`
}

// startDeadLetterWatch listens for max-deliveries advisories and starts the retention sweep. A bus whose account may
// not read advisories still parks messages before their final deliveries; only the last net is missing.
func (b *NATSBus) startDeadLetterWatch() {
	subject := "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + b.stream + ".*"
	if _, err := b.nc.Subscribe(subject, func(msg *nats.Msg) {
		var adv maxDeliveriesAdvisory
		if json.Unmarshal(msg.Data, &adv) != nil || adv.Stream != b.stream || !b.deadLetterConsumer(adv.Consumer) {
			return
		}
		go b.adoptExhausted(adv)
	}); err != nil {
		log.Warn().Err(err).Msg("max-deliveries advisories not watched; messages are still parked before their last deliveries")
	}
	go b.sweepLoop()
}

// adoptExhausted parks a message the broker stopped redelivering, reading it back from the source stream.
func (b *NATSBus) adoptExhausted(adv maxDeliveriesAdvisory) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var lastErr error
	wait := exhaustRetryBase
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
			}
			wait *= 3
		}
		src, err := b.js.Stream(ctx, b.stream)
		if err != nil {
			lastErr = err
			continue
		}
		raw, err := src.GetMsg(ctx, adv.StreamSeq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			log.Error().Str("consumer", adv.Consumer).Uint64("stream_seq", adv.StreamSeq).Msg("message exhausted its deliveries and is already gone from its stream")
			b.auditBestEffort(auditEntry{Kind: auditExhaustedLost, Consumer: adv.Consumer, Reason: "source message already expired", Detail: map[string]any{"stream_seq": adv.StreamSeq}})
			dlqExhausted.Add(1)
			return
		}
		if err != nil {
			lastErr = err
			continue
		}
		lastErr = b.storeDeadLetter(ctx, deadLetterInput{
			stream: b.stream, seq: adv.StreamSeq, subject: raw.Subject, data: raw.Data, header: raw.Header,
			durable: adv.Consumer, attempts: adv.Deliveries, failure: "every delivery ended without an answer",
		})
		if lastErr == nil {
			dlqAdopted.Add(1)
			b.auditBestEffort(auditEntry{Kind: auditExhaustedParked, Consumer: adv.Consumer, DLQID: deadLetterID(b.stream, adv.StreamSeq, adv.Consumer)})
			return
		}
	}
	dlqExhausted.Add(1)
	log.Error().Err(lastErr).Str("consumer", adv.Consumer).Uint64("stream_seq", adv.StreamSeq).
		Msg("message exhausted its deliveries and could not be parked; it stays on its stream until the stream's retention removes it")
	b.auditBestEffort(auditEntry{Kind: auditExhaustedLost, Consumer: adv.Consumer, Reason: clipFailure(lastErr), Detail: map[string]any{"stream_seq": adv.StreamSeq}})
}
