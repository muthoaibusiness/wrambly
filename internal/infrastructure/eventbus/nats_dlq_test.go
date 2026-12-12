package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const dlqTestTopic = "jobs.dlq-test"

// fastRetries shortens the retry schedule so a test does not wait out minutes.
func fastRetries(t *testing.T) {
	t.Helper()
	old := retrySchedule
	retrySchedule = []time.Duration{10 * time.Millisecond}
	t.Cleanup(func() { retrySchedule = old })
}

func eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func dlqMsgs(t *testing.T, b *NATSBus) uint64 {
	t.Helper()
	s, _, err := b.ensureDLQ(t.Context())
	if err != nil {
		t.Fatalf("ensureDLQ: %v", err)
	}
	info, err := s.Info(t.Context())
	if err != nil {
		t.Fatalf("dlq info: %v", err)
	}
	return info.State.Msgs
}

// auditCounts reads how many entries of each kind the append-only audit holds.
func auditCounts(t *testing.T, b *NATSBus) map[string]uint64 {
	t.Helper()
	h, err := b.dlq(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	info, err := h.audit.Info(t.Context(), jetstream.WithSubjectFilter(b.auditSubjectPrefix()+".>"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]uint64{}
	for subject, n := range info.State.Subjects {
		out[subject[strings.LastIndex(subject, ".")+1:]] = n
	}
	return out
}

// auditEntries returns every audit entry of one kind, oldest first.
func auditEntries(t *testing.T, b *NATSBus, kind string) []auditEntry {
	t.Helper()
	h, err := b.dlq(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var out []auditEntry
	info, _ := h.audit.Info(t.Context())
	for seq := info.State.FirstSeq; seq != 0 && seq <= info.State.LastSeq; seq++ {
		raw, err := h.audit.GetMsg(t.Context(), seq)
		if err != nil {
			continue
		}
		var e auditEntry
		if json.Unmarshal(raw.Data, &e) == nil && e.Kind == kind {
			out = append(out, e)
		}
	}
	return out
}

func manualConsumer(t *testing.T, b *NATSBus) jetstream.Consumer {
	t.Helper()
	stream, err := b.js.Stream(t.Context(), b.stream)
	if err != nil {
		t.Fatal(err)
	}
	cons, err := stream.CreateOrUpdateConsumer(t.Context(), jetstream.ConsumerConfig{
		Durable: "manual", AckPolicy: jetstream.AckExplicitPolicy, FilterSubjects: []string{b.subject(dlqTestTopic)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return cons
}

// parkOne publishes a message on the source stream, fails it to the DLQ by hand (as a consumer would after its last
// attempt) and returns the DLQ id. The source message is left unterminated unless term is set.
func parkOne(t *testing.T, b *NATSBus, payload string, term bool) string {
	t.Helper()
	ctx := t.Context()
	if err := b.Publish(ctx, dlqTestTopic, "", []byte(payload)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	batch, err := manualConsumer(t, b).Fetch(1, jetstream.FetchMaxWait(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	var id string
	for m := range batch.Messages() {
		meta, _ := m.Metadata()
		if err := b.publishDeadLetter(ctx, m, meta, "manual", errors.New("boom")); err != nil {
			t.Fatalf("publishDeadLetter: %v", err)
		}
		id = deadLetterID(meta.Stream, meta.Sequence.Stream, "manual")
		if term {
			_ = m.Term()
		}
	}
	if id == "" {
		t.Fatal("no message fetched")
	}
	return id
}

func grantFor(t *testing.T, b *NATSBus, consumer string, max int) ReplayGrant {
	t.Helper()
	g, err := b.GrantReplay(t.Context(), GrantRequest{GrantedBy: "lead@test", Reason: "incident 42", Consumer: consumer, MaxRecords: max, TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func replayAs(t *testing.T, b *NATSBus, g ReplayGrant, f ReplayFilter, o ReplayOptions) ReplayResult {
	t.Helper()
	o.Actor, o.GrantID = "operator@test", g.ID
	res, err := b.ReplayDeadLetters(t.Context(), f, o)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	return res
}

func collect(t *testing.T, b *NATSBus, group string) (*[]Message, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var got []Message
	subscribeInBackground(t, t.Context(), b, dlqTestTopic, group, 1, nil, func(_ context.Context, m Message) error {
		mu.Lock()
		got = append(got, m)
		mu.Unlock()
		return nil
	})
	return &got, &mu
}

func count(mu *sync.Mutex, got *[]Message) int {
	mu.Lock()
	defer mu.Unlock()
	return len(*got)
}

// forge puts a record on the DLQ stream the way anyone allowed to publish there could.
func forge(t *testing.T, b *NATSBus, id, consumer, subject, stream string, originSeq uint64, gen string, data string) {
	t.Helper()
	if _, _, err := b.ensureDLQ(t.Context()); err != nil {
		t.Fatal(err)
	}
	h := nats.Header{}
	h.Set(hdrDLQID, id)
	h.Set(hdrOriginCons, consumer)
	h.Set(hdrOriginSubject, subject)
	h.Set(hdrOriginStream, stream)
	h.Set(hdrOriginSeq, strconv.FormatUint(originSeq, 10))
	if gen != "" {
		h.Set(hdrReplayGen, gen)
	}
	if _, err := b.js.PublishMsg(t.Context(), &nats.Msg{Subject: b.dlqSubjectPrefix() + ".forged", Data: []byte(data), Header: h}); err != nil {
		t.Fatal(err)
	}
}

func TestRetryDelayAndPolicyBounds(t *testing.T) {
	want := map[uint64]time.Duration{0: time.Second, 1: time.Second, 2: 5 * time.Second, 3: 30 * time.Second, 4: 2 * time.Minute, 5: 10 * time.Minute, 9: 10 * time.Minute}
	for n, d := range want {
		if got := retryDelay(n); got != d {
			t.Errorf("retryDelay(%d) = %s, want %s", n, got, d)
		}
	}
	for in, want := range map[int]int{0: defaultDeadLetterAttempts, 3: 3, 10: natsMaxDeliver - 1, 99: natsMaxDeliver - 1} {
		p, _ := deadLetterPolicy(WithDeadLetter(context.Background(), DeadLetterPolicy{MaxAttempts: in}))
		if p.MaxAttempts != want {
			t.Errorf("MaxAttempts %d clamped to %d, want %d", in, p.MaxAttempts, want)
		}
	}
	if _, ok := deadLetterPolicy(context.Background()); ok {
		t.Error("a context without the option must not dead-letter")
	}
}

func TestDeadLetter_StreamsDoNotOverlap(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	if err := b.Publish(ctx, dlqTestTopic, "", []byte("x")); err != nil {
		t.Fatal(err)
	}
	h, err := b.dlq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	src, _ := b.js.Stream(ctx, b.stream)
	srcInfo, _ := src.Info(ctx)
	dlqInfo, _ := h.stream.Info(ctx)
	auditInfo, _ := h.audit.Info(ctx)
	if got := srcInfo.Config.Subjects; len(got) != 1 || got[0] != b.prefix+".>" {
		t.Fatalf("source subjects = %v", got)
	}
	if got := dlqInfo.Config.Subjects; len(got) != 1 || got[0] != b.prefix+"-dlq.>" {
		t.Fatalf("dlq subjects = %v", got)
	}
	if got := auditInfo.Config.Subjects; len(got) != 1 || got[0] != b.prefix+"-dlq-audit.>" {
		t.Fatalf("audit subjects = %v", got)
	}
	before := srcInfo.State.Msgs
	for _, subject := range []string{b.dlqSubjectPrefix() + ".c", b.auditSubjectPrefix() + ".grant"} {
		if _, err := b.js.PublishMsg(ctx, &nats.Msg{Subject: subject, Data: []byte("d")}); err != nil {
			t.Fatal(err)
		}
	}
	if srcInfo, _ = src.Info(ctx); srcInfo.State.Msgs != before {
		t.Fatalf("a DLQ or audit publish reached the source stream (%d -> %d)", before, srcInfo.State.Msgs)
	}
	if dlqInfo.Config.Discard != jetstream.DiscardNew {
		t.Fatalf("dlq discard = %v", dlqInfo.Config.Discard)
	}
	if !auditInfo.Config.DenyDelete || !auditInfo.Config.DenyPurge {
		t.Fatal("the audit stream must refuse deletes and purges")
	}
}

// The dead-letter stream keeps records exactly as long as the source stream keeps messages, and follows a change.
func TestDeadLetter_RetentionFollowsSourceStream(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	h, err := b.dlq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	src, _ := b.js.Stream(ctx, b.stream)
	info, _ := src.Info(ctx)
	if h.maxAge != info.Config.MaxAge || h.maxAge == 0 {
		t.Fatalf("dlq retention %s, source %s", h.maxAge, info.Config.MaxAge)
	}
	cfg := info.Config
	cfg.MaxAge = 72 * time.Hour
	if _, err := b.js.UpdateStream(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if h, err = b.dlq(ctx); err != nil || h.maxAge != 72*time.Hour {
		t.Fatalf("after the source changed: %v, %v", h, err)
	}
	dlqInfo, _ := h.stream.Info(ctx)
	if dlqInfo.Config.MaxAge != 72*time.Hour {
		t.Fatalf("dlq stream MaxAge = %s", dlqInfo.Config.MaxAge)
	}
}

func TestDeadLetter_ParksAfterMaxAttemptsAndKeepsSourceMessage(t *testing.T) {
	fastRetries(t)
	b := newTestNATSBus(t)
	var calls atomic.Int32
	ctx := WithDeadLetter(t.Context(), DeadLetterPolicy{MaxAttempts: 3})
	subscribeInBackground(t, ctx, b, dlqTestTopic, "dlq-group", 1, nil, func(context.Context, Message) error {
		calls.Add(1)
		return errors.New("database unavailable: password=hunter2")
	})
	if err := b.Publish(t.Context(), dlqTestTopic, "key-1", []byte(`{"task_id":"t1"}`)); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "one dead letter", func() bool { return dlqMsgs(t, b) == 1 })
	time.Sleep(300 * time.Millisecond)
	if n := calls.Load(); n != 3 {
		t.Fatalf("handler ran %d times, want exactly 3 (no redelivery after Term)", n)
	}

	h, _ := b.dlq(t.Context())
	raw, err := h.stream.GetMsg(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw.Data) != `{"task_id":"t1"}` {
		t.Errorf("payload altered: %q", raw.Data)
	}
	durable := b.durable("dlq-group", []string{dlqTestTopic})
	hdr := raw.Header
	if hdr.Get(hdrOriginStream) != b.stream || hdr.Get(hdrOriginSeq) != "1" || hdr.Get(hdrOriginSubject) != b.subject(dlqTestTopic) ||
		hdr.Get(hdrOriginCons) != durable || hdr.Get(hdrAttempts) != "3" || hdr.Get(hdrKey) != "key-1" {
		t.Errorf("headers lost the origin: %v", hdr)
	}
	if want := deadLetterID(b.stream, 1, durable); hdr.Get(hdrDLQID) != want || hdr.Get(nats.MsgIdHdr) != want {
		t.Errorf("dlq id = %q / %q, want %q", hdr.Get(hdrDLQID), hdr.Get(nats.MsgIdHdr), want)
	}
	// The failure text is clipped and carries no payload, only the handler's own words.
	if len([]rune(hdr.Get(hdrFailure))) > dlqErrorRunes {
		t.Error("failure text not clipped")
	}

	// Term must not delete the source message: the stream keeps it until MaxAge.
	src, _ := b.js.Stream(t.Context(), b.stream)
	if _, err := src.GetMsg(t.Context(), 1); err != nil {
		t.Fatalf("terminated message is gone from the source stream: %v", err)
	}
	cons, _ := src.Consumer(t.Context(), durable)
	ci, _ := cons.Info(t.Context())
	if ci.NumAckPending != 0 || ci.NumPending != 0 {
		t.Errorf("consumer still holds the message: ackPending=%d pending=%d", ci.NumAckPending, ci.NumPending)
	}
	// The consumer is registered for monitoring and for the exhaustion advisory.
	if _, err := h.state.Get(t.Context(), registryKey(durable)); err != nil {
		t.Errorf("dead-lettering consumer not registered: %v", err)
	}
}

func TestDeadLetter_WithoutPolicyNeverParks(t *testing.T) {
	fastRetries(t)
	b := newTestNATSBus(t)
	var calls atomic.Int32
	subscribeInBackground(t, t.Context(), b, dlqTestTopic, "plain", 1, nil, func(context.Context, Message) error {
		if calls.Add(1) == 1 {
			return errors.New("transient")
		}
		return nil
	})
	if err := b.Publish(t.Context(), dlqTestTopic, "", []byte("x")); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "redelivery", func() bool { return calls.Load() >= 2 })
	if n := dlqMsgs(t, b); n != 0 {
		t.Fatalf("a subscription without the policy wrote %d dead letters", n)
	}
}

func TestDeadLetter_CrashBeforeTermPublishesOnce(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	if err := b.Publish(ctx, dlqTestTopic, "", []byte("payload")); err != nil {
		t.Fatal(err)
	}
	batch, err := manualConsumer(t, b).Fetch(1, jetstream.FetchMaxWait(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	before := DeadLetterMetrics().DuplicatePublishes
	for m := range batch.Messages() {
		meta, _ := m.Metadata()
		// The first publish succeeds and the process dies before Term; the redelivery publishes again.
		for i := 0; i < 2; i++ {
			if err := b.publishDeadLetter(ctx, m, meta, "manual", errors.New("boom")); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := dlqMsgs(t, b); got != 1 {
		t.Fatalf("dlq holds %d records, want 1", got)
	}
	if got := DeadLetterMetrics().DuplicatePublishes; got != before+1 {
		t.Fatalf("duplicate publishes = %d, want %d", got, before+1)
	}
}

// fakeMsg is a jetstream.Msg whose terminate can be made to fail.
type fakeMsg struct {
	jetstream.Msg
	meta    *jetstream.MsgMetadata
	termErr error
	termed  bool
	naked   bool
}

func (f *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) { return f.meta, nil }
func (f *fakeMsg) Data() []byte                              { return []byte("x") }
func (f *fakeMsg) Subject() string                           { return "warmbly-test." + dlqTestTopic }
func (f *fakeMsg) Headers() nats.Header                      { return nats.Header{} }
func (f *fakeMsg) TermWithReason(string) error               { f.termed = true; return f.termErr }
func (f *fakeMsg) NakWithDelay(time.Duration) error          { f.naked = true; return nil }

func TestDeadLetter_UnavailableDLQLeavesMessageForRetry(t *testing.T) {
	url := startEmbeddedNATS(t)
	b, err := NewNATS(NATSConfig{URL: url, StreamName: "warmbly-test", SubjectPrefix: "warmbly-test"})
	if err != nil {
		t.Fatal(err)
	}
	b.nc.Close() // the bus can no longer reach any stream
	m := &fakeMsg{meta: &jetstream.MsgMetadata{NumDelivered: 3, Stream: "warmbly-test", Sequence: jetstream.SequencePair{Stream: 7}}}
	before := DeadLetterMetrics().PublishFailures
	if b.failDelivery(t.Context(), m, "c", DeadLetterPolicy{MaxAttempts: 3}, errors.New("e")) {
		t.Fatal("a message was reported parked while the DLQ was unreachable")
	}
	if m.termed {
		t.Fatal("the source message was terminated without a stored dead letter")
	}
	if DeadLetterMetrics().PublishFailures != before+1 {
		t.Fatal("the failure was not counted")
	}
	m.meta.NumDelivered = 2
	if b.failDelivery(t.Context(), m, "c", DeadLetterPolicy{MaxAttempts: 3}, errors.New("e")) {
		t.Fatal("a message below the attempt ceiling must not be parked")
	}
	// Past the ceiling with the DLQ still down, the handler is allowed to run again rather than the message being skipped.
	m.meta.NumDelivered = 9
	if b.parkExhausted(t.Context(), m, "c", DeadLetterPolicy{MaxAttempts: 8}) || m.termed {
		t.Fatal("an unparked message must go back to the handler, not be dropped")
	}
}

func TestDeadLetter_TermFailureStillRecoversByRepublish(t *testing.T) {
	b := newTestNATSBus(t)
	if err := b.Publish(t.Context(), dlqTestTopic, "", []byte("x")); err != nil {
		t.Fatal(err)
	}
	m := &fakeMsg{termErr: errors.New("connection lost"), meta: &jetstream.MsgMetadata{NumDelivered: 3, Stream: b.stream, Sequence: jetstream.SequencePair{Stream: 1}}}
	if b.failDelivery(t.Context(), m, "c", DeadLetterPolicy{MaxAttempts: 3}, errors.New("e")) {
		t.Fatal("a failed terminate must leave the message to be retried")
	}
	// The redelivery runs the same path and the DLQ already holds the record under the same id.
	b.failDelivery(t.Context(), m, "c", DeadLetterPolicy{MaxAttempts: 3}, errors.New("e"))
	if n := dlqMsgs(t, b); n != 1 {
		t.Fatalf("dlq holds %d records after a retried terminate, want 1", n)
	}
}

// A delivery past the ceiling means an earlier one never reported back. The message is parked without running the
// handler again, and a terminate that fails is retried instead of letting the handler run.
func TestDeadLetter_DeliveriesPastTheCeilingAreParkedNotRun(t *testing.T) {
	b := newTestNATSBus(t)
	if err := b.Publish(t.Context(), dlqTestTopic, "", []byte("poison")); err != nil {
		t.Fatal(err)
	}
	meta := func(n uint64) *jetstream.MsgMetadata {
		return &jetstream.MsgMetadata{NumDelivered: n, Stream: b.stream, Sequence: jetstream.SequencePair{Stream: 1}}
	}
	p := DeadLetterPolicy{MaxAttempts: 8}
	if m := (&fakeMsg{meta: meta(8)}); b.parkExhausted(t.Context(), m, "c", p) || m.termed {
		t.Fatal("the ceiling delivery itself still runs the handler")
	}
	m := &fakeMsg{meta: meta(9)}
	if !b.parkExhausted(t.Context(), m, "c", p) || !m.termed || dlqMsgs(t, b) != 1 {
		t.Fatal("delivery 9 must be parked and terminated")
	}
	m = &fakeMsg{meta: meta(10), termErr: errors.New("lost")}
	if !b.parkExhausted(t.Context(), m, "c", p) || !m.naked || dlqMsgs(t, b) != 1 {
		t.Fatalf("delivery 10 with a failing terminate must be retried without running the handler (naked=%v)", m.naked)
	}
}

// The broker stops redelivering after the last delivery and says so in an advisory. Parking then reads the message
// back from the source stream, so a process that died on every attempt still leaves a dead letter.
func TestDeadLetter_AdvisoryParksMessagesTheBrokerGaveUpOn(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	if err := b.Publish(ctx, dlqTestTopic, "", []byte("never answered")); err != nil {
		t.Fatal(err)
	}
	stream, _ := b.js.Stream(ctx, b.stream)
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "crashy", AckPolicy: jetstream.AckExplicitPolicy, FilterSubjects: []string{b.subject(dlqTestTopic)},
		MaxDeliver: 2, AckWait: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	b.registerDeadLetterConsumer(ctx, "crashy", []string{b.subject(dlqTestTopic)}, DeadLetterPolicy{MaxAttempts: 1})
	// Two deliveries, neither acknowledged (the process died both times), then a pull that is waiting when the broker
	// would deliver a third time, which is when it gives up and publishes the advisory.
	for i := 0; i < 3; i++ {
		batch, err := cons.Fetch(1, jetstream.FetchMaxWait(2*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for range batch.Messages() {
		}
	}
	eventually(t, 15*time.Second, "advisory to park the message", func() bool { return dlqMsgs(t, b) == 1 })
	h, _ := b.dlq(ctx)
	raw, _ := h.stream.GetMsg(ctx, 1)
	if string(raw.Data) != "never answered" || raw.Header.Get(hdrOriginCons) != "crashy" || raw.Header.Get(hdrAttempts) != "2" {
		t.Fatalf("parked record = %q %v", raw.Data, raw.Header)
	}
	eventually(t, 5*time.Second, "audit entry", func() bool { return auditCounts(t, b)[auditExhaustedParked] == 1 })
}

// A consumer nobody registered as dead-lettering is none of the advisory handler's business.
func TestDeadLetter_AdvisoryIgnoresUnregisteredConsumers(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	b.registerDeadLetterConsumer(ctx, "someone", []string{b.subject(dlqTestTopic)}, DeadLetterPolicy{})
	if err := b.Publish(ctx, dlqTestTopic, "", []byte("x")); err != nil {
		t.Fatal(err)
	}
	stream, _ := b.js.Stream(ctx, b.stream)
	cons, _ := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: "other", AckPolicy: jetstream.AckExplicitPolicy, FilterSubjects: []string{b.subject(dlqTestTopic)},
		MaxDeliver: 1, AckWait: 200 * time.Millisecond,
	})
	batch, _ := cons.Fetch(1, jetstream.FetchMaxWait(3*time.Second))
	for range batch.Messages() {
	}
	time.Sleep(1500 * time.Millisecond)
	if n := dlqMsgs(t, b); n != 0 {
		t.Fatalf("an unregistered consumer's message was parked (%d)", n)
	}
}

func TestDeadLetter_StreamsAreInertWithoutDeadLetters(t *testing.T) {
	b := newTestNATSBus(t)
	h, err := b.dlqLookup(t.Context())
	if err != nil || h != nil {
		t.Fatalf("lookup before anything was created = %v, %v", h, err)
	}
	src := b.DeadLetterDiagnose(t.Context(), time.Now())
	if len(src.Metrics) == 0 || src.Metrics[0].Count == nil || *src.Metrics[0].Count != 0 {
		t.Fatalf("an absent queue must read as zero, got %+v", src.Metrics)
	}
	if h, _ = b.dlqLookup(t.Context()); h != nil {
		t.Fatal("reading the metrics created the queue")
	}
}

func TestDeadLetter_GrantValidation(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	for name, r := range map[string]GrantRequest{
		"nobody grants":     {Reason: "x", Consumer: "c"},
		"no reason":         {GrantedBy: "a", Consumer: "c"},
		"blanket grant":     {GrantedBy: "a", Reason: "x"},
		"whitespace actor":  {GrantedBy: "  ", Reason: "x", Consumer: "c"},
		"whitespace reason": {GrantedBy: "a", Reason: "  ", Consumer: "c"},
	} {
		if _, err := b.GrantReplay(ctx, r); err == nil {
			t.Errorf("%s: grant accepted", name)
		}
	}
	g, err := b.GrantReplay(ctx, GrantRequest{GrantedBy: "a", Reason: "x", Consumer: "c", MaxRecords: 5000, TTL: 90 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if g.MaxRecords != replayMaxLimit || g.ExpiresAt.Sub(g.CreatedAt) != grantMaxTTL {
		t.Fatalf("grant not clamped: %+v", g)
	}
	entries := auditEntries(t, b, auditGrant)
	if len(entries) != 1 || entries[0].Actor != "a" || entries[0].GrantID != g.ID || entries[0].Reason != "x" {
		t.Fatalf("grant not audited: %+v", entries)
	}
}

func TestDeadLetter_ReplayNeedsActorAndGrant(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	parkOne(t, b, "p", true)
	if _, err := b.ReplayDeadLetters(ctx, ReplayFilter{}, ReplayOptions{}); err == nil {
		t.Fatal("a replay with no actor must be refused")
	}
	if _, err := b.ReplayDeadLetters(ctx, ReplayFilter{}, ReplayOptions{Actor: "a"}); err == nil {
		t.Fatal("a replay with no grant must be refused")
	}
	if _, err := b.ReplayDeadLetters(ctx, ReplayFilter{}, ReplayOptions{Actor: "a", GrantID: "no-such-grant"}); err == nil {
		t.Fatal("an unknown grant must be refused")
	}
	g := grantFor(t, b, "manual", 5)
	if _, err := b.ReplayDeadLetters(ctx, ReplayFilter{}, ReplayOptions{Actor: "a", GrantID: g.ID, Now: func() time.Time { return time.Now().Add(2 * time.Hour) }}); err == nil {
		t.Fatal("an expired grant must be refused")
	}
	if _, err := b.ReplayDeadLetters(ctx, ReplayFilter{Consumer: "other"}, ReplayOptions{Actor: "a", GrantID: g.ID}); err == nil {
		t.Fatal("a filter outside the grant must be refused")
	}
	if n := auditCounts(t, b)[auditRun]; n != 0 {
		t.Fatalf("%d runs were audited though none started", n)
	}
	// A dry run needs no grant and leaves no trace.
	res, err := b.ReplayDeadLetters(ctx, ReplayFilter{}, ReplayOptions{Actor: "a", DryRun: true})
	if err != nil || res.WouldReplay != 1 || res.Replayed != 0 {
		t.Fatalf("dry run = %+v, %v", res, err)
	}
	if got := auditCounts(t, b); got[auditRun] != 0 || got[auditIntent] != 0 {
		t.Fatalf("a dry run wrote audit entries: %v", got)
	}
}

func TestDeadLetter_ReplayIsIdempotentAndAudited(t *testing.T) {
	b := newTestNATSBus(t)
	id := parkOne(t, b, `{"n":1}`, true)
	got, mu := collect(t, b, "normal")
	g := grantFor(t, b, "manual", 5)

	res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{})
	if res.Replayed != 1 || len(res.IDs) != 1 || res.IDs[0] != id || res.RunID == "" {
		t.Fatalf("first replay = %+v", res)
	}
	// A fresh consumer sees the original message (it is still on the stream) and then the replayed copy.
	eventually(t, 5*time.Second, "replayed delivery", func() bool { return count(mu, got) == 2 })

	again := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{})
	if again.Replayed != 0 || again.SkippedDone != 1 {
		t.Fatalf("second replay = %+v", again)
	}
	time.Sleep(300 * time.Millisecond)
	if n := count(mu, got); n != 2 {
		t.Fatalf("handler saw %d deliveries, want 2 (original + one replay)", n)
	}

	counts := auditCounts(t, b)
	if counts[auditGrant] != 1 || counts[auditRun] != 2 || counts[auditRunEnd] != 2 || counts[auditIntent] != 1 || counts[auditReplayed] != 1 {
		t.Fatalf("audit counts = %v", counts)
	}
	replayed := auditEntries(t, b, auditReplayed)
	if replayed[0].Actor != "operator@test" || replayed[0].GrantID != g.ID || replayed[0].DLQID != id || replayed[0].RunID != res.RunID {
		t.Fatalf("replayed entry does not say who, under which grant and for what: %+v", replayed[0])
	}
	if intent := auditEntries(t, b, auditIntent); len(intent) != 1 || intent[0].Actor != "operator@test" {
		t.Fatalf("intent entry = %+v", intent)
	}
	// The grant was spent once, and only once.
	h, _ := b.dlq(t.Context())
	spent, err := b.loadGrant(t.Context(), h, g.ID, time.Now())
	if err != nil || spent.Used != 1 {
		t.Fatalf("grant after replay = %+v, %v", spent, err)
	}
	st, err := b.DeadLetterStats(t.Context())
	if err != nil || st.Stored != 1 || st.Replayed != 1 {
		t.Fatalf("stats = %+v, %v", st, err)
	}
}

// A grant allows a number of records; racing and repeated runs cannot spend more.
func TestDeadLetter_GrantLimitHolds(t *testing.T) {
	b := newTestNATSBus(t)
	for i := 0; i < 3; i++ {
		parkOne(t, b, "p"+strconv.Itoa(i), true)
	}
	g := grantFor(t, b, "manual", 2)
	res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{})
	if res.Replayed != 2 || res.SkippedGrant != 1 {
		t.Fatalf("replay under a 2-record grant = %+v", res)
	}
	if more := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{}); more.Replayed != 0 {
		t.Fatalf("a spent grant replayed %d more", more.Replayed)
	}
	// The record the grant could not cover is claimable again by a run under a new grant.
	g2 := grantFor(t, b, "manual", 5)
	if res := replayAs(t, b, g2, ReplayFilter{}, ReplayOptions{}); res.Replayed != 1 {
		t.Fatalf("second grant replayed %d, want the one left over", res.Replayed)
	}
}

func TestDeadLetter_ConcurrentReplaysPublishOnce(t *testing.T) {
	b := newTestNATSBus(t)
	parkOne(t, b, "p", true)
	got, mu := collect(t, b, "normal")
	g := grantFor(t, b, "manual", 50)
	var wg sync.WaitGroup
	var replayed atomic.Int32
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := b.ReplayDeadLetters(t.Context(), ReplayFilter{}, ReplayOptions{Actor: "racer", GrantID: g.ID})
			if err != nil {
				t.Error(err)
				return
			}
			replayed.Add(int32(res.Replayed))
		}()
	}
	wg.Wait()
	if replayed.Load() != 1 {
		t.Fatalf("%d runs published the record, want exactly 1", replayed.Load())
	}
	eventually(t, 5*time.Second, "deliveries", func() bool { return count(mu, got) >= 2 })
	time.Sleep(300 * time.Millisecond)
	if n := count(mu, got); n != 2 {
		t.Fatalf("consumer saw %d deliveries, want 2 (original + one replay)", n)
	}
	h, _ := b.dlq(t.Context())
	if spent, _ := b.loadGrant(t.Context(), h, g.ID, time.Now()); spent.Used != 1 {
		t.Fatalf("racing runs spent %d records of the grant, want 1", spent.Used)
	}
}

func TestDeadLetter_ReplayLeaseAndCrashRecovery(t *testing.T) {
	b := newTestNATSBus(t)
	id := parkOne(t, b, "p", true)
	h, _ := b.dlq(t.Context())
	g := grantFor(t, b, "manual", 5)
	t0 := time.Now().Add(-time.Minute)
	// A run that claimed the record a minute ago and died left it replaying.
	if _, err := h.state.Create(t.Context(), stateKey(id), replayRecord{State: replayStateReplaying, Actor: "x", Attempts: 1, ClaimedAt: t0, UpdatedAt: t0}.bytes()); err != nil {
		t.Fatal(err)
	}
	within := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{})
	if within.SkippedLeased != 1 || within.Replayed != 0 {
		t.Fatalf("inside the lease = %+v", within)
	}
	after := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{Lease: 30 * time.Second})
	if after.Replayed != 1 {
		t.Fatalf("after the lease = %+v", after)
	}
	entry, _ := h.state.Get(t.Context(), stateKey(id))
	if !strings.Contains(string(entry.Value()), `"state":"replayed"`) || !strings.Contains(string(entry.Value()), `"attempts":2`) {
		t.Fatalf("state after takeover = %s", entry.Value())
	}
}

// A run that published and died before marking the record, or whose publish was acknowledged but the acknowledgement
// lost, is retried under the same message id: the broker collapses the second publish, so the consumer sees one replay.
func TestDeadLetter_CrashAfterPublishAndLostAckAreCollapsed(t *testing.T) {
	for _, state := range []string{replayStateReplaying, replayStateFailed} {
		t.Run(state, func(t *testing.T) {
			b := newTestNATSBus(t)
			id := parkOne(t, b, "p", true)
			h, _ := b.dlq(t.Context())
			g := grantFor(t, b, "manual", 5)
			t0 := time.Now().Add(-time.Hour)
			if _, err := h.state.Create(t.Context(), stateKey(id), replayRecord{State: state, Actor: "crashed", Attempts: 1, ClaimedAt: t0, UpdatedAt: t0, Error: "ack lost"}.bytes()); err != nil {
				t.Fatal(err)
			}
			// What the earlier run did before it died or lost the acknowledgement: the copy is already on the stream.
			if _, err := b.js.PublishMsg(t.Context(), &nats.Msg{Subject: b.subject(dlqTestTopic), Data: []byte("p"), Header: nats.Header{nats.MsgIdHdr: []string{"replay:" + id}}}); err != nil {
				t.Fatal(err)
			}
			got, mu := collect(t, b, "normal")
			res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{})
			if res.Replayed != 1 {
				t.Fatalf("recovery run = %+v", res)
			}
			eventually(t, 5*time.Second, "deliveries", func() bool { return count(mu, got) >= 2 })
			time.Sleep(300 * time.Millisecond)
			if n := count(mu, got); n != 2 {
				t.Fatalf("consumer saw %d messages, want 2 (original + the one replay copy)", n)
			}
			if e := auditEntries(t, b, auditReplayed); len(e) != 1 || e[0].Detail["duplicate"] != true {
				t.Fatalf("recovery was not recorded as a collapsed duplicate: %+v", e)
			}
		})
	}
}

// Only a message that is still on the source stream, unchanged, read by the consumer that failed it, is replayed.
func TestDeadLetter_ReplayRefusesWhatItCannotVerify(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	manualConsumer(t, b)
	ack, err := b.js.Publish(ctx, b.subject(dlqTestTopic), []byte("real payload"))
	if err != nil {
		t.Fatal(err)
	}
	topic, other := b.subject(dlqTestTopic), b.subject("jobs.some-other-topic")
	forge(t, b, "a:1:x", "manual", "other-system.secrets", b.stream, ack.Sequence, "", "real payload") // outside the prefix
	forge(t, b, "a:2:x", "manual", b.dlqSubjectPrefix()+".x", b.stream, ack.Sequence, "", "real payload")
	forge(t, b, "a:3:x", "manual", other, b.stream, ack.Sequence, "", "real payload")                         // inside the prefix, not the consumer's topic
	forge(t, b, "a:4:x", "no-such-consumer", topic, b.stream, ack.Sequence, "", "real payload")               // consumer gone
	forge(t, b, "a:5:x", "manual", topic, b.stream, ack.Sequence, "", "tampered payload")                     // payload differs
	forge(t, b, "a:6:x", "manual", topic, b.stream, 99999, "", "real payload")                                // source expired or never existed
	forge(t, b, "a:7:x", "manual", topic, "another-stream", ack.Sequence, "", "real payload")                 // other stream
	forge(t, b, "a:8:x", "manual", topic, b.stream, 0, "", "real payload")                                    // no sequence
	forge(t, b, "a:9:x", "manual", topic, b.stream, ack.Sequence, strconv.Itoa(replayMaxGen), "real payload") // replayed too often
	got, mu := collect(t, b, "normal")
	g := grantFor(t, b, "manual", 50)
	before := DeadLetterMetrics().Refused

	res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{})
	// Record 4 names another consumer, so the grant's consumer filter never selects it; the other five fail verification.
	if res.Replayed != 0 {
		t.Fatalf("an unverifiable record was replayed: %+v", res)
	}
	if res.SkippedNotAllowed != 5 || res.SkippedSourceMismatch != 1 || res.SkippedSourceGone != 1 || res.SkippedGeneration != 1 {
		t.Fatalf("refusals = %+v", res)
	}
	g2, err := b.GrantReplay(ctx, GrantRequest{GrantedBy: "lead@test", Reason: "x", Consumer: "no-such-consumer"})
	if err != nil {
		t.Fatal(err)
	}
	if res := replayAs(t, b, g2, ReplayFilter{}, ReplayOptions{}); res.SkippedNotAllowed != 1 || res.Replayed != 0 {
		t.Fatalf("a record for a consumer that no longer exists = %+v", res)
	}
	time.Sleep(300 * time.Millisecond)
	if n := count(mu, got); n != 1 { // only the real source message the new consumer reads from the stream
		t.Fatalf("consumer saw %d messages, want 1 (the original); a refused record reached the bus", n)
	}
	if refused := auditCounts(t, b)[auditRefused]; refused != 9 {
		t.Fatalf("audit holds %d refusals, want 9", refused)
	}
	if DeadLetterMetrics().Refused < before+9 {
		t.Fatal("refusals were not counted")
	}
	if e := auditEntries(t, b, auditRefused); e[0].Actor != "operator@test" || e[0].Reason == "" || e[0].DLQID == "" {
		t.Fatalf("a refusal entry does not say who was refused what and why: %+v", e[0])
	}
}

// A replayed message that keeps failing is parked again carrying its generation, and replay stops at the ceiling.
func TestDeadLetter_ReplayLoopStopsAtGenerationCeiling(t *testing.T) {
	fastRetries(t)
	b := newTestNATSBus(t)
	ctx := WithDeadLetter(t.Context(), DeadLetterPolicy{MaxAttempts: 2})
	subscribeInBackground(t, ctx, b, dlqTestTopic, "loop", 1, nil, func(context.Context, Message) error {
		return errors.New("always failing")
	})
	if err := b.Publish(t.Context(), dlqTestTopic, "", []byte("poison")); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "first dead letter", func() bool { return dlqMsgs(t, b) == 1 })
	g := grantFor(t, b, b.durable("loop", []string{dlqTestTopic}), 20)
	for want := uint64(2); want <= 4; want++ {
		if res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{}); res.Replayed != 1 {
			t.Fatalf("replay toward %d records = %+v", want, res)
		}
		eventually(t, 10*time.Second, "replayed message parked again", func() bool { return dlqMsgs(t, b) == want })
	}
	res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{})
	if res.Replayed != 0 || res.SkippedGeneration != 1 {
		t.Fatalf("after the ceiling = %+v, want one record skipped for generation and nothing replayed", res)
	}
}

func TestDeadLetter_ReplayBatchesAndFilters(t *testing.T) {
	b := newTestNATSBus(t)
	for i := 0; i < 5; i++ {
		parkOne(t, b, "p"+strconv.Itoa(i), true)
	}
	g := grantFor(t, b, "manual", 50)
	dry, _ := b.ReplayDeadLetters(t.Context(), ReplayFilter{}, ReplayOptions{Actor: "a", Limit: 3, DryRun: true})
	if dry.WouldReplay != 3 || dry.Replayed != 0 {
		t.Fatalf("dry run = %+v", dry)
	}
	one := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{Limit: 2})
	if one.Replayed != 2 {
		t.Fatalf("batch = %+v", one)
	}
	rest := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{Limit: 10, AfterSeq: one.LastSeq})
	if rest.Replayed != 3 {
		t.Fatalf("resumed = %+v", rest)
	}
	none, _ := b.ReplayDeadLetters(t.Context(), ReplayFilter{Consumer: "someone-else"}, ReplayOptions{Actor: "a", DryRun: true})
	if none.WouldReplay != 0 {
		t.Fatalf("a consumer filter that matches nothing counted %+v", none)
	}
}

// Failures and refusals count toward the run's limit, so a store of unreplayable records cannot be walked at will.
func TestDeadLetter_LimitCountsRefusals(t *testing.T) {
	b := newTestNATSBus(t)
	manualConsumer(t, b)
	for i := 0; i < 6; i++ {
		forge(t, b, "f:"+strconv.Itoa(i)+":x", "manual", b.subject("jobs.some-other-topic"), b.stream, 1, "", "x")
	}
	g := grantFor(t, b, "manual", 50)
	res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{Limit: 3})
	if res.SkippedNotAllowed != 3 || res.Scanned > 4 {
		t.Fatalf("limit not applied to refusals: %+v", res)
	}
}

func TestDeadLetter_RetentionExpiryIsObservable(t *testing.T) {
	b := newTestNATSBus(t)
	ctx := t.Context()
	id := parkOne(t, b, "p", true)
	h, _ := b.dlq(ctx)
	now := time.Now()
	if n, _, err := b.dlqExpiry(ctx, h, now); err != nil || n != 0 {
		t.Fatalf("a fresh record is expiring: %d, %v", n, err)
	}
	late := now.Add(h.maxAge * 4 / 5) // past 75 percent of the retention
	n, oldest, err := b.dlqExpiry(ctx, h, late)
	if err != nil || n != 1 || oldest < h.maxAge*3/4 {
		t.Fatalf("near expiry: %d, %s, %v", n, oldest, err)
	}
	src := b.DeadLetterDiagnose(ctx, late)
	metric := func(id string) *int64 {
		for _, m := range src.Metrics {
			if m.ID == id && m.ScopeID == dlqScope {
				return m.Count
			}
		}
		return nil
	}
	if c := metric("dead_letters_expiring"); c == nil || *c != 1 {
		t.Fatalf("expiring metric = %v", c)
	}
	if c := metric("dead_letters"); c == nil || *c != 1 {
		t.Fatalf("depth metric = %v", c)
	}
	// Replayed records are no longer at risk.
	g := grantFor(t, b, "manual", 5)
	if res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{}); res.Replayed != 1 || res.IDs[0] != id {
		t.Fatalf("replay = %+v", res)
	}
	if n, _, _ := b.dlqExpiry(ctx, h, late); n != 0 {
		t.Fatalf("a replayed record still counts as expiring (%d)", n)
	}
	// The sweep publishes the gauge a process can export.
	dlqExpiring.Store(-1)
	b.sweepDeadLetters(ctx)
	if got := DeadLetterMetrics().Expiring; got != 0 {
		t.Fatalf("sweep gauge = %d", got)
	}
}

// A replay whose source message has expired says so, durably and in the counters.
func TestDeadLetter_ExpiredSourceIsRecorded(t *testing.T) {
	b := newTestNATSBus(t)
	parkOne(t, b, "p", true)
	src, _ := b.js.Stream(t.Context(), b.stream)
	if err := src.DeleteMsg(t.Context(), 1); err != nil { // what the stream's retention does to old messages
		t.Fatal(err)
	}
	g := grantFor(t, b, "manual", 5)
	res := replayAs(t, b, g, ReplayFilter{}, ReplayOptions{})
	if res.Replayed != 0 || res.SkippedSourceGone != 1 {
		t.Fatalf("replay of an expired source = %+v", res)
	}
	if e := auditEntries(t, b, auditRefused); len(e) != 1 || e[0].Reason != refuseGone {
		t.Fatalf("expiry not audited: %+v", e)
	}
}

func TestDeadLetter_DiagnoseReportsRetriesFailuresAndTheQueue(t *testing.T) {
	fastRetries(t)
	b := newTestNATSBus(t)
	ctx := WithDeadLetter(t.Context(), DeadLetterPolicy{MaxAttempts: 9})
	var calls atomic.Int32
	subscribeInBackground(t, ctx, b, dlqTestTopic, "diag", 1, nil, func(context.Context, Message) error {
		calls.Add(1)
		return errors.New("down")
	})
	if err := b.Publish(t.Context(), dlqTestTopic, "", []byte("x")); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "retries", func() bool { return calls.Load() >= 2 })
	out := b.DeadLetterDiagnose(t.Context(), time.Now())
	var haveConsumer bool
	for _, m := range out.Metrics {
		if m.ScopeID == b.durable("diag", []string{dlqTestTopic}) && m.ID == "dead_letter_consumer_redelivered" && m.Count != nil {
			haveConsumer = true
		}
	}
	if !haveConsumer {
		t.Fatalf("retrying consumer missing from the metrics: %+v", out.Metrics)
	}
	if DeadLetterMetrics().Retried == 0 {
		t.Fatal("retries were not counted")
	}
	var _ DeadLetterDiagnostics = b
}
