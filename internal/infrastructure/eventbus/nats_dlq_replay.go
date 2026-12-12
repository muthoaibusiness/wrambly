package eventbus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog/log"
)

const (
	replayDefaultLimit = 100
	replayMaxLimit     = 1000
	replayScanCap      = 10000
	replayDefaultLease = 10 * time.Minute
	replayMaxGen       = 3
	grantDefaultTTL    = time.Hour
	grantMaxTTL        = 24 * time.Hour
)

// Audit entry kinds. Each is also the last token of the audit subject, so the broker counts them per kind.
const (
	auditGrant           = "grant"
	auditRun             = "run"
	auditRunEnd          = "run_end"
	auditIntent          = "intent"
	auditReplayed        = "replayed"
	auditReplayFailed    = "replay_failed"
	auditRefused         = "refused"
	auditExhaustedParked = "exhausted_parked"
	auditExhaustedLost   = "exhausted_lost"
)

// auditEntry is one line of the append-only replay audit.
type auditEntry struct {
	Kind     string         `json:"kind"`
	At       time.Time      `json:"at"`
	Actor    string         `json:"actor,omitempty"`
	RunID    string         `json:"run_id,omitempty"`
	GrantID  string         `json:"grant_id,omitempty"`
	DLQID    string         `json:"dlq_id,omitempty"`
	Consumer string         `json:"consumer,omitempty"`
	Reason   string         `json:"reason,omitempty"`
	Detail   map[string]any `json:"detail,omitempty"`
}

// audit appends one entry and waits for the broker to store it. Callers that guard an action treat an error as a refusal.
func (b *NATSBus) audit(ctx context.Context, e auditEntry) error {
	e.At = time.Now().UTC()
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if _, err := b.js.Publish(pctx, b.auditSubjectPrefix()+"."+e.Kind, data); err != nil {
		return fmt.Errorf("append audit entry: %w", err)
	}
	return nil
}

// auditBestEffort is for outcomes recorded after the fact: the action already happened, so a failure is logged.
func (b *NATSBus) auditBestEffort(e auditEntry) {
	if _, err := b.dlq(context.Background()); err != nil {
		log.Warn().Err(err).Str("kind", e.Kind).Msg("audit entry not written")
		return
	}
	if err := b.audit(context.Background(), e); err != nil {
		log.Warn().Err(err).Str("kind", e.Kind).Msg("audit entry not written")
	}
}

// ReplayGrant is a durable, bounded permission to replay dead letters.
type ReplayGrant struct {
	ID           string    `json:"id"`
	GrantedBy    string    `json:"granted_by"`
	Reason       string    `json:"reason"`
	Consumer     string    `json:"consumer,omitempty"`
	DeadLetterID string    `json:"dead_letter_id,omitempty"`
	MaxRecords   int       `json:"max_records"`
	Used         int       `json:"used"`
	CreatedAt    time.Time `json:"created_at"`
	ExpiresAt    time.Time `json:"expires_at"`
}

// GrantRequest asks for a replay grant. A grant always names a consumer or one dead letter, never everything.
type GrantRequest struct {
	GrantedBy    string
	Reason       string
	Consumer     string
	DeadLetterID string
	MaxRecords   int
	TTL          time.Duration
}

func grantKey(id string) string { return "grant." + id }

// GrantReplay records who allowed a replay, for what and for how long, and writes it to the audit before it exists.
func (b *NATSBus) GrantReplay(ctx context.Context, r GrantRequest) (ReplayGrant, error) {
	var g ReplayGrant
	r.GrantedBy, r.Reason = strings.TrimSpace(r.GrantedBy), strings.TrimSpace(r.Reason)
	switch {
	case r.GrantedBy == "":
		return g, errors.New("eventbus nats: a replay grant names who grants it")
	case r.Reason == "":
		return g, errors.New("eventbus nats: a replay grant states why")
	case r.Consumer == "" && r.DeadLetterID == "":
		return g, errors.New("eventbus nats: a replay grant names a consumer or one dead letter")
	}
	if r.MaxRecords <= 0 {
		r.MaxRecords = replayDefaultLimit
	}
	if r.MaxRecords > replayMaxLimit {
		r.MaxRecords = replayMaxLimit
	}
	if r.TTL <= 0 {
		r.TTL = grantDefaultTTL
	}
	if r.TTL > grantMaxTTL {
		r.TTL = grantMaxTTL
	}
	h, err := b.dlq(ctx)
	if err != nil {
		return g, err
	}
	now := time.Now().UTC()
	g = ReplayGrant{
		ID: uuid.NewString(), GrantedBy: r.GrantedBy, Reason: clipText(r.Reason), Consumer: r.Consumer, DeadLetterID: r.DeadLetterID,
		MaxRecords: r.MaxRecords, CreatedAt: now, ExpiresAt: now.Add(r.TTL),
	}
	if err := b.audit(ctx, auditEntry{Kind: auditGrant, Actor: g.GrantedBy, GrantID: g.ID, Consumer: g.Consumer, DLQID: g.DeadLetterID, Reason: g.Reason,
		Detail: map[string]any{"max_records": g.MaxRecords, "expires_at": g.ExpiresAt}}); err != nil {
		return ReplayGrant{}, fmt.Errorf("grant not created, audit unavailable: %w", err)
	}
	value, _ := json.Marshal(g)
	if _, err := h.auth.Create(ctx, grantKey(g.ID), value); err != nil {
		return ReplayGrant{}, fmt.Errorf("eventbus nats: store replay grant: %w", err)
	}
	return g, nil
}

var (
	errGrantMissing   = errors.New("replay grant not found or expired")
	errGrantExhausted = errors.New("replay grant has no records left")
)

func (b *NATSBus) loadGrant(ctx context.Context, h *dlqHandles, id string, now time.Time) (ReplayGrant, error) {
	var g ReplayGrant
	e, err := h.auth.Get(ctx, grantKey(id))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return g, errGrantMissing
	}
	if err != nil {
		return g, err
	}
	if err := json.Unmarshal(e.Value(), &g); err != nil || !now.Before(g.ExpiresAt) {
		return ReplayGrant{}, errGrantMissing
	}
	return g, nil
}

// spendGrant takes one record from a grant with a compare-and-swap, so racing runs cannot spend more than it allows.
func (b *NATSBus) spendGrant(ctx context.Context, h *dlqHandles, id string, now time.Time) error {
	for try := 0; try < 6; try++ {
		e, err := h.auth.Get(ctx, grantKey(id))
		if err != nil {
			return errGrantMissing
		}
		var g ReplayGrant
		if json.Unmarshal(e.Value(), &g) != nil || !now.Before(g.ExpiresAt) {
			return errGrantMissing
		}
		if g.Used >= g.MaxRecords {
			return errGrantExhausted
		}
		g.Used++
		value, _ := json.Marshal(g)
		if _, err := h.auth.Update(ctx, grantKey(id), value, e.Revision()); err == nil {
			return nil
		}
	}
	return errors.New("replay grant busy")
}

// ReplayFilter narrows which dead letters a replay considers. The zero value matches every record.
type ReplayFilter struct {
	Consumer     string
	OriginStream string
	EventID      string
	DeadLetterID string
	Since, Until time.Time
}

// ReplayOptions bounds one replay run.
type ReplayOptions struct {
	// Actor is recorded in the audit trail. Required.
	Actor string
	// GrantID names the grant that allows this run. Required unless DryRun.
	GrantID string
	// Limit caps records acted on in this run (replayed, failed or refused). Zero means 100; the maximum is 1000.
	Limit int
	// AfterSeq resumes a scan after a DLQ sequence.
	AfterSeq uint64
	// DryRun counts what would be replayed and changes nothing, audit included.
	DryRun bool
	// Lease is how long a claimed record is left alone before another run may take it over. Zero means 10 minutes.
	Lease time.Duration
	// MaxGeneration stops a record that was replayed and failed again from looping. Zero means 3.
	MaxGeneration int
	// Now is a clock for tests.
	Now func() time.Time
}

// ReplayResult reports one run.
type ReplayResult struct {
	RunID             string
	Scanned           int
	Replayed          int
	WouldReplay       int
	SkippedDone       int
	SkippedLeased     int
	SkippedGeneration int
	// SkippedNotAllowed counts records whose subject the original consumer does not read, or that are malformed.
	SkippedNotAllowed int
	// SkippedSourceGone counts records whose source message expired, so they can no longer be verified.
	SkippedSourceGone int
	// SkippedSourceMismatch counts records that do not match the message on the source stream.
	SkippedSourceMismatch int
	SkippedGrant          int
	Failed                int
	LastSeq               uint64
	IDs                   []string
}

const (
	replayStateReplaying = "replaying"
	replayStateReplayed  = "replayed"
	replayStateFailed    = "failed"
)

type replayRecord struct {
	State      string    `json:"state"`
	Actor      string    `json:"actor"`
	GrantID    string    `json:"grant_id,omitempty"`
	RunID      string    `json:"run_id,omitempty"`
	Attempts   int       `json:"attempts"`
	ClaimedAt  time.Time `json:"claimed_at"`
	UpdatedAt  time.Time `json:"updated_at"`
	Generation int       `json:"generation"`
	Error      string    `json:"error,omitempty"`
}

func (r replayRecord) bytes() []byte {
	out, _ := json.Marshal(r)
	return out
}

func matches(f ReplayFilter, hdr nats.Header, at time.Time) bool {
	if f.Consumer != "" && hdr.Get(hdrOriginCons) != f.Consumer {
		return false
	}
	if f.OriginStream != "" && hdr.Get(hdrOriginStream) != f.OriginStream {
		return false
	}
	if f.EventID != "" && hdr.Get(hdrEventID) != f.EventID {
		return false
	}
	if f.DeadLetterID != "" && hdr.Get(hdrDLQID) != f.DeadLetterID {
		return false
	}
	if !f.Since.IsZero() && at.Before(f.Since) {
		return false
	}
	if !f.Until.IsZero() && at.After(f.Until) {
		return false
	}
	return true
}

type replayOutcome int

const (
	replayOK replayOutcome = iota
	replayWould
	replayDone
	replayLeased
	replayFailed
	replayGeneration
	replayNotAllowed
	replayGone
	replayMismatch
	replayNoGrant
)

// Why a record was refused. They go to the audit and the log verbatim.
const (
	refuseMalformed  = "dead letter is malformed"
	refuseStream     = "dead letter does not come from this bus's stream"
	refuseConsumer   = "the consumer that failed it no longer exists"
	refuseSubject    = "the original consumer does not read this subject"
	refuseGone       = "the source message has expired and cannot be verified"
	refuseMismatch   = "the dead letter does not match the message on the source stream"
	refuseGeneration = "replayed too many times already"
)

type replayRun struct {
	o         ReplayOptions
	id        string
	grant     *ReplayGrant
	now       func() time.Time
	h         *dlqHandles
	src       jetstream.Stream
	consumers map[string][]string
}

type deadRecord struct {
	id, origin, consumer, originStream string
	originSeq                          uint64
	data                               []byte
	hdr                                nats.Header
	gen                                int
}

// ReplayDeadLetters republishes dead letters to the subject they came from. It reads the DLQ stream, and republishes a
// record only when the original consumer still reads that subject and the same message, byte for byte, is still on the
// source stream. Every real run needs a grant and is audited before it publishes anything. A crash between the publish
// and the mark leaves the record claimed; once its lease lapses a later run publishes it again under the same message
// id, which the broker collapses while its duplicate window lasts, so replay is at-least-once and the consumer's own
// idempotency absorbs a repeat.
func (b *NATSBus) ReplayDeadLetters(ctx context.Context, f ReplayFilter, o ReplayOptions) (ReplayResult, error) {
	var res ReplayResult
	o.Actor = strings.TrimSpace(o.Actor)
	if o.Actor == "" {
		return res, errors.New("eventbus nats: replay requires an actor")
	}
	if o.Limit <= 0 {
		o.Limit = replayDefaultLimit
	}
	if o.Limit > replayMaxLimit {
		o.Limit = replayMaxLimit
	}
	if o.Lease <= 0 {
		o.Lease = replayDefaultLease
	}
	if o.MaxGeneration <= 0 {
		o.MaxGeneration = replayMaxGen
	}
	now := o.Now
	if now == nil {
		now = time.Now
	}
	h, err := b.dlq(ctx)
	if err != nil {
		return res, err
	}
	run := &replayRun{o: o, now: now, h: h, consumers: map[string][]string{}}
	if run.src, err = b.js.Stream(ctx, b.stream); err != nil {
		return res, fmt.Errorf("eventbus nats: read source stream: %w", err)
	}

	if !o.DryRun {
		if strings.TrimSpace(o.GrantID) == "" {
			return res, errors.New("eventbus nats: replay requires a grant")
		}
		g, err := b.loadGrant(ctx, h, o.GrantID, now())
		if err != nil {
			return res, err
		}
		// The grant narrows the run; a filter that contradicts it is a mistake, not something to widen.
		if g.Consumer != "" {
			if f.Consumer != "" && f.Consumer != g.Consumer {
				return res, errors.New("eventbus nats: the filter names a consumer the grant does not cover")
			}
			f.Consumer = g.Consumer
		}
		if g.DeadLetterID != "" {
			if f.DeadLetterID != "" && f.DeadLetterID != g.DeadLetterID {
				return res, errors.New("eventbus nats: the filter names a dead letter the grant does not cover")
			}
			f.DeadLetterID = g.DeadLetterID
		}
		run.grant, run.id = &g, uuid.NewString()
		res.RunID = run.id
		if err := b.audit(ctx, auditEntry{Kind: auditRun, Actor: o.Actor, RunID: run.id, GrantID: g.ID, Consumer: f.Consumer, DLQID: f.DeadLetterID,
			Detail: map[string]any{"limit": o.Limit, "after_seq": o.AfterSeq}}); err != nil {
			return res, fmt.Errorf("replay not started, audit unavailable: %w", err)
		}
		defer func() {
			b.auditBestEffort(auditEntry{Kind: auditRunEnd, Actor: o.Actor, RunID: run.id, GrantID: g.ID, Detail: map[string]any{
				"replayed": res.Replayed, "failed": res.Failed, "refused": res.SkippedNotAllowed + res.SkippedSourceGone + res.SkippedSourceMismatch + res.SkippedGrant,
				"scanned": res.Scanned, "last_seq": res.LastSeq,
			}})
		}()
	}

	info, err := h.stream.Info(ctx)
	if err != nil {
		return res, fmt.Errorf("eventbus nats: read dead-letter stream: %w", err)
	}
	if info.State.Msgs == 0 {
		return res, nil
	}
	first := info.State.FirstSeq
	if o.AfterSeq >= first {
		first = o.AfterSeq + 1
	}
	acted := 0
	for seq := first; seq <= info.State.LastSeq && acted < o.Limit && res.Scanned < replayScanCap; seq++ {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		raw, err := h.stream.GetMsg(ctx, seq)
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				continue
			}
			return res, fmt.Errorf("eventbus nats: read dead letter %d: %w", seq, err)
		}
		res.Scanned++
		res.LastSeq = seq
		if !matches(f, raw.Header, raw.Time) || raw.Header.Get(hdrDLQID) == "" {
			continue
		}
		rec := deadRecord{
			id: raw.Header.Get(hdrDLQID), origin: raw.Header.Get(hdrOriginSubject), consumer: raw.Header.Get(hdrOriginCons),
			originStream: raw.Header.Get(hdrOriginStream), data: raw.Data, hdr: raw.Header,
		}
		rec.originSeq, _ = strconv.ParseUint(raw.Header.Get(hdrOriginSeq), 10, 64)
		rec.gen, _ = strconv.Atoi(raw.Header.Get(hdrReplayGen))

		outcome := b.replayOne(ctx, run, rec)
		switch outcome {
		case replayDone:
			res.SkippedDone++
		case replayLeased:
			res.SkippedLeased++
		case replayWould:
			res.WouldReplay++
			res.IDs = append(res.IDs, rec.id)
			acted++
		case replayOK:
			res.Replayed++
			res.IDs = append(res.IDs, rec.id)
			acted++
		case replayFailed:
			res.Failed++
			acted++
		case replayGeneration:
			res.SkippedGeneration++
			acted++
		case replayNotAllowed:
			res.SkippedNotAllowed++
			acted++
		case replayGone:
			res.SkippedSourceGone++
			acted++
		case replayMismatch:
			res.SkippedSourceMismatch++
			acted++
		case replayNoGrant:
			res.SkippedGrant++
			acted++
		}
	}
	return res, nil
}

// verifyReplayable reports why a dead letter may not be replayed, or "" when it may. The dead letter is only a claim:
// the consumer's live subscription and the source stream are what decide.
func (b *NATSBus) verifyReplayable(ctx context.Context, run *replayRun, r deadRecord) (reason string, transient error) {
	if r.originStream != b.stream {
		return refuseStream, nil
	}
	if r.consumer == "" || r.originSeq == 0 || !strings.HasPrefix(r.origin, b.prefix+".") {
		return refuseMalformed, nil
	}
	filters, known := run.consumers[r.consumer]
	if !known {
		c, err := b.js.Consumer(ctx, b.stream, r.consumer)
		switch {
		case errors.Is(err, jetstream.ErrConsumerNotFound):
		case err != nil:
			return "", err
		default:
			ci, err := c.Info(ctx)
			if err != nil {
				return "", err
			}
			filters = append(append(filters, ci.Config.FilterSubjects...), ci.Config.FilterSubject)
		}
		run.consumers[r.consumer] = filters
	}
	if len(filters) == 0 {
		return refuseConsumer, nil
	}
	if !slices.Contains(filters, r.origin) {
		return refuseSubject, nil
	}
	src, err := run.src.GetMsg(ctx, r.originSeq)
	switch {
	case errors.Is(err, jetstream.ErrMsgNotFound):
		return refuseGone, nil
	case err != nil:
		return "", err
	}
	if src.Subject != r.origin || !bytes.Equal(src.Data, r.data) {
		return refuseMismatch, nil
	}
	return "", nil
}

func (b *NATSBus) refuse(ctx context.Context, run *replayRun, r deadRecord, reason string, outcome replayOutcome) replayOutcome {
	dlqRefused.Add(1)
	log.Warn().Str("dlq_id", r.id).Str("consumer", r.consumer).Str("reason", reason).Msg("dead letter not replayed")
	if !run.o.DryRun {
		b.auditBestEffort(auditEntry{Kind: auditRefused, Actor: run.o.Actor, RunID: run.id, GrantID: run.o.GrantID, DLQID: r.id, Consumer: r.consumer, Reason: reason})
	}
	return outcome
}

func (b *NATSBus) replayOne(ctx context.Context, run *replayRun, r deadRecord) replayOutcome {
	if r.gen >= run.o.MaxGeneration {
		return b.refuse(ctx, run, r, refuseGeneration, replayGeneration)
	}
	reason, transient := b.verifyReplayable(ctx, run, r)
	if transient != nil {
		log.Error().Err(transient).Str("dlq_id", r.id).Msg("dead letter could not be verified; left for a later run")
		return replayFailed
	}
	switch reason {
	case "":
	case refuseGone:
		return b.refuse(ctx, run, r, reason, replayGone)
	case refuseMismatch:
		return b.refuse(ctx, run, r, reason, replayMismatch)
	default:
		return b.refuse(ctx, run, r, reason, replayNotAllowed)
	}

	kv, key, now := run.h.state, stateKey(r.id), run.now()
	claim := replayRecord{State: replayStateReplaying, Actor: run.o.Actor, GrantID: run.o.GrantID, RunID: run.id, Attempts: 1, ClaimedAt: now, UpdatedAt: now, Generation: r.gen + 1}

	entry, err := kv.Get(ctx, key)
	var rev uint64
	switch {
	case errors.Is(err, jetstream.ErrKeyNotFound):
		if run.o.DryRun {
			return replayWould
		}
		if rev, err = kv.Create(ctx, key, claim.bytes()); err != nil {
			// Another run claimed it between the read and the create.
			return replayLeased
		}
	case err != nil:
		log.Error().Err(err).Str("dlq_id", r.id).Msg("dead-letter replay state unreadable")
		return replayFailed
	default:
		var cur replayRecord
		_ = json.Unmarshal(entry.Value(), &cur)
		if cur.State == replayStateReplayed {
			return replayDone
		}
		if cur.State == replayStateReplaying && now.Sub(cur.ClaimedAt) < run.o.Lease {
			return replayLeased
		}
		if run.o.DryRun {
			return replayWould
		}
		claim.Attempts = cur.Attempts + 1
		if rev, err = kv.Update(ctx, key, claim.bytes(), entry.Revision()); err != nil {
			return replayLeased
		}
	}

	// From here the record is claimed: any stop short of the publish leaves it failed, which the next run may take.
	stop := func(why string, cause error) replayOutcome {
		failed := claim
		failed.State, failed.Error, failed.UpdatedAt = replayStateFailed, clipText(why+": "+cause.Error()), now
		if _, uerr := kv.Update(ctx, key, failed.bytes(), rev); uerr != nil {
			log.Warn().Err(uerr).Str("dlq_id", r.id).Msg("dead-letter replay failure not recorded; the lease will lapse")
		}
		return replayFailed
	}
	if err := b.spendGrant(ctx, run.h, run.o.GrantID, now); err != nil {
		stop("grant", err)
		return b.refuse(ctx, run, r, "replay grant refused: "+err.Error(), replayNoGrant)
	}
	if err := b.audit(ctx, auditEntry{Kind: auditIntent, Actor: run.o.Actor, RunID: run.id, GrantID: run.o.GrantID, DLQID: r.id, Consumer: r.consumer,
		Detail: map[string]any{"subject": r.origin, "origin_seq": r.originSeq, "attempt": claim.Attempts}}); err != nil {
		return stop("audit", err)
	}

	out := nats.Header{}
	// One message id per record: a publish whose acknowledgement was lost is collapsed by the broker when it is retried.
	out.Set(nats.MsgIdHdr, "replay:"+r.id)
	out.Set(hdrReplayOf, r.id)
	out.Set(hdrReplayGen, strconv.Itoa(r.gen+1))
	for _, h := range []string{hdrEventID, hdrKey} {
		if v := r.hdr.Get(h); v != "" {
			out.Set(h, v)
		}
	}
	ack, perr := b.js.PublishMsg(ctx, &nats.Msg{Subject: r.origin, Data: r.data, Header: out})
	if perr != nil {
		dlqReplayFail.Add(1)
		log.Error().Err(perr).Str("dlq_id", r.id).Str("actor", run.o.Actor).Msg("dead-letter replay publish failed")
		b.auditBestEffort(auditEntry{Kind: auditReplayFailed, Actor: run.o.Actor, RunID: run.id, GrantID: run.o.GrantID, DLQID: r.id, Consumer: r.consumer, Reason: clipFailure(perr)})
		return stop("publish", perr)
	}
	done := claim
	done.State, done.UpdatedAt = replayStateReplayed, now
	if _, uerr := kv.Update(ctx, key, done.bytes(), rev); uerr != nil {
		log.Warn().Err(uerr).Str("dlq_id", r.id).Msg("dead letter republished but not marked; a later run may publish it again after the lease")
	}
	dlqReplayed.Add(1)
	b.auditBestEffort(auditEntry{Kind: auditReplayed, Actor: run.o.Actor, RunID: run.id, GrantID: run.o.GrantID, DLQID: r.id, Consumer: r.consumer,
		Detail: map[string]any{"duplicate": ack.Duplicate, "generation": r.gen + 1}})
	log.Info().Str("dlq_id", r.id).Str("actor", run.o.Actor).Int("generation", r.gen+1).Bool("duplicate", ack.Duplicate).Msg("dead letter replayed")
	return replayOK
}
