package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/google/uuid"
	"github.com/warmbly/warmbly/internal/app/advanced"
	"github.com/warmbly/warmbly/internal/errx"
	"github.com/warmbly/warmbly/internal/events"
	"github.com/warmbly/warmbly/internal/infrastructure/codec"
	"github.com/warmbly/warmbly/internal/infrastructure/eventbus"
	"github.com/warmbly/warmbly/internal/models"
	"github.com/warmbly/warmbly/internal/repository"
)

// The fakes below stand in for Postgres and enforce the contract the SQL promises:
// one logged row per (task, event_key), the stored row returned on a repeat.

type fakeTasks struct {
	repository.TaskRepository
	task *repository.CampaignTask
}

func (f fakeTasks) GetCampaignTask(context.Context, uuid.UUID) (*repository.CampaignTask, error) {
	return f.task, nil
}

type fakeProgress struct {
	repository.CampaignProgressRepository
	opened, clicked atomic.Int32
}

func (f *fakeProgress) GetStepSentAt(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) (*time.Time, error) {
	return nil, nil
}
func (f *fakeProgress) RecordEmailOpened(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, bool) error {
	f.opened.Add(1)
	return nil
}
func (f *fakeProgress) RecordEmailClicked(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) error {
	f.clicked.Add(1)
	return nil
}
func (f *fakeProgress) UnrecordEmailClicked(context.Context, uuid.UUID, uuid.UUID, uuid.UUID) error {
	return nil
}

type fakeCampaigns struct {
	repository.CampaignRepository
	c *models.Campaign
}

func (f fakeCampaigns) GetByID(context.Context, uuid.UUID) (*models.Campaign, error) { return f.c, nil }

type fakeContacts struct{ repository.ContactRepository }

func (fakeContacts) GetByID(context.Context, uuid.UUID) (*models.Contact, *errx.Error) {
	return &models.Contact{Email: "lead@prospect.test"}, nil
}

// fakeDedupe is the processed-events table. never makes MarkProcessed a no-op, which is
// what a crash between the effects and the mark looks like to the next delivery.
type fakeDedupe struct {
	mu    sync.Mutex
	seen  map[string]bool
	never bool
}

func (f *fakeDedupe) IsProcessed(_ context.Context, task uuid.UUID, typ, hash string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen[task.String()+typ+hash], nil
}
func (f *fakeDedupe) MarkProcessed(_ context.Context, task uuid.UUID, typ, hash string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.never {
		if f.seen == nil {
			f.seen = map[string]bool{}
		}
		f.seen[task.String()+typ+hash] = true
	}
	return nil
}

type fakeOpens struct {
	repository.EmailOpenRepository
	mu   sync.Mutex
	rows map[string]*repository.EmailOpen
	n    int
}

func (f *fakeOpens) Insert(_ context.Context, o *repository.EmailOpen) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rows == nil {
		f.rows = map[string]*repository.EmailOpen{}
	}
	if o.EventKey != "" {
		k := o.TaskID.String() + "/" + o.EventKey
		if _, ok := f.rows[k]; ok {
			o.Duplicate = true
			return nil
		}
		f.rows[k] = o
	}
	f.n++
	return nil
}
func (f *fakeOpens) count() int { f.mu.Lock(); defer f.mu.Unlock(); return f.n }

type fakeClicks struct {
	repository.LinkClickRepository
	mu   sync.Mutex
	rows map[string]*repository.LinkClick
}

func (f *fakeClicks) Insert(_ context.Context, c *repository.LinkClick) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rows == nil {
		f.rows = map[string]*repository.LinkClick{}
	}
	k := c.TaskID.String() + "/" + c.EventKey
	if c.EventKey == "" {
		k = uuid.NewString() // no key, no uniqueness: every insert is a row
	}
	if prev, ok := f.rows[k]; ok {
		c.Duplicate, c.ID, c.Machine, c.MachineReason, c.AnnouncePending = true, prev.ID, prev.Machine, prev.MachineReason, prev.AnnouncePending
		return nil
	}
	c.ID = uuid.New()
	cp := *c
	f.rows[k] = &cp
	return nil
}
func (f *fakeClicks) CountRecentOtherLinks(context.Context, uuid.UUID, string, *uuid.UUID, string, time.Time) (int, error) {
	return 0, nil
}
func (f *fakeClicks) HasHumanClickOn(_ context.Context, task uuid.UUID, _ *uuid.UUID, _ string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.rows {
		if c.TaskID == task && !c.Machine {
			return true, nil
		}
	}
	return false, nil
}
func (f *fakeClicks) relabel() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.rows {
		c.Machine, c.MachineReason = true, repository.LinkClickReasonBurst
	}
}
func (f *fakeClicks) count() int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.rows) }

type fakeAdvanced struct {
	advanced.Service
	mu       sync.Mutex
	webhooks []uuid.UUID
	instants atomic.Int32
}

func (f *fakeAdvanced) FireInstantActions(context.Context, uuid.UUID, uuid.UUID, uuid.UUID, string) {
	f.instants.Add(1)
}
func (f *fakeAdvanced) EmitCampaignEvent(ctx context.Context, _ uuid.UUID, _ models.WebhookEventType, _ map[string]any) {
	f.mu.Lock()
	f.webhooks = append(f.webhooks, repository.SendResultEffectEventID(ctx))
	f.mu.Unlock()
}
func (f *fakeAdvanced) distinct() map[uuid.UUID]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[uuid.UUID]int{}
	for _, id := range f.webhooks {
		out[id]++
	}
	return out
}

type rig struct {
	tc       *TrackingConsumer
	opens    *fakeOpens
	clicks   *fakeClicks
	progress *fakeProgress
	dedupe   *fakeDedupe
	adv      *fakeAdvanced
	task     uuid.UUID
}

func newRig(never bool) *rig {
	org, camp, contact, seq, task := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	r := &rig{opens: &fakeOpens{}, clicks: &fakeClicks{}, progress: &fakeProgress{}, dedupe: &fakeDedupe{never: never}, adv: &fakeAdvanced{}, task: task}
	r.tc = &TrackingConsumer{
		codec:                codec.NewJSON(),
		topic:                events.TopicTrackingEvents,
		taskRepo:             fakeTasks{task: &repository.CampaignTask{TaskID: task, CampaignID: &camp, ContactID: &contact, SequenceID: &seq}},
		campaignProgressRepo: r.progress,
		campaignRepo:         fakeCampaigns{c: &models.Campaign{ID: camp, UserID: uuid.NewString(), OrganizationID: &org}},
		contactRepo:          fakeContacts{},
		dedupeRepo:           r.dedupe,
		linkClicks:           r.clicks,
		opens:                r.opens,
		advancedService:      r.adv,
	}
	return r
}

func (r *rig) open(id string) *events.TrackingEvent {
	e := &events.TrackingEvent{EventType: events.EventTypeEmailOpened, TaskID: r.task.String(), Timestamp: time.Now().UTC().Format(time.RFC3339Nano), UserAgent: str("Mozilla/5.0 Thunderbird"), IPHash: str("h")}
	if id != "" {
		e.EventID = &id
	}
	return e
}

func (r *rig) click(id string) *events.TrackingEvent {
	e := r.open(id)
	e.EventType, e.OriginalURL, e.LinkID = events.EventTypeEmailClicked, str("https://example.test/p"), str(uuid.NewString())
	return e
}

func deliverConcurrently(t *testing.T, tc *TrackingConsumer, e *events.TrackingEvent, n int) {
	t.Helper()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ev := *e // each delivery decodes its own copy
			if err := tc.HandleTrackingEvent(context.Background(), &ev); err != nil {
				t.Errorf("HandleTrackingEvent: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
}

// Many consumers (or one, many times) handling one open at once, before any of them has marked it
// processed: one logged open, and every webhook they emit carries the same event id.
func TestConcurrentDeliveryOfOneOpenLogsOnceAndEmitsOneWebhookID(t *testing.T) {
	r := newRig(false)
	deliverConcurrently(t, r.tc, r.open(uuid.NewString()), 24)
	if n := r.opens.count(); n != 1 {
		t.Fatalf("%d opens logged, want 1", n)
	}
	if ids := r.adv.distinct(); len(ids) != 1 {
		t.Fatalf("webhook ids = %v, want one (so the receiver sees one X-Warmbly-Event-Id)", ids)
	}
	// The stamp is a compare-and-set in SQL, so repeating it is harmless; the fake only counts calls.
	if r.progress.opened.Load() == 0 {
		t.Fatal("the step was never stamped opened")
	}
}

func TestSeparateOpensAreSeparateEvents(t *testing.T) {
	r := newRig(false)
	for i := 0; i < 3; i++ {
		_ = r.tc.HandleTrackingEvent(context.Background(), r.open(uuid.NewString()))
	}
	if n := r.opens.count(); n != 3 {
		t.Fatalf("%d opens logged, want one per request", n)
	}
}

func TestConcurrentDeliveryOfOneClickLogsOnce(t *testing.T) {
	r := newRig(false)
	deliverConcurrently(t, r.tc, r.click(uuid.NewString()), 24)
	if n := r.clicks.count(); n != 1 {
		t.Fatalf("%d clicks logged, want 1", n)
	}
	if ids := r.adv.distinct(); len(ids) != 1 {
		t.Fatalf("webhook ids = %v, want one", ids)
	}
}

// A click a burst relabelled stays relabelled when its event is delivered again before it was marked processed.
func TestRedeliveredClickDefersToTheStoredLabel(t *testing.T) {
	r := newRig(true)
	e := r.click(uuid.NewString())
	_ = r.tc.HandleTrackingEvent(context.Background(), e)
	stamps, hooks := r.progress.clicked.Load(), len(r.adv.distinct())
	r.clicks.relabel()
	_ = r.tc.HandleTrackingEvent(context.Background(), e)
	if r.clicks.count() != 1 || r.progress.clicked.Load() != stamps || len(r.adv.distinct()) != hooks {
		t.Fatalf("a relabelled click was counted again: rows %d, stamps %d->%d, webhook ids %d->%d",
			r.clicks.count(), stamps, r.progress.clicked.Load(), hooks, len(r.adv.distinct()))
	}
}

// An event from an edge that predates event_id is still written once.
func TestEventsWithoutAnIDAreStillWrittenOnce(t *testing.T) {
	r := newRig(true)
	e := r.open("")
	for i := 0; i < 3; i++ {
		ev := *e
		_ = r.tc.HandleTrackingEvent(context.Background(), &ev)
	}
	if n := r.opens.count(); n != 1 {
		t.Fatalf("%d opens logged for one payload delivered three times", n)
	}
	if ids := r.adv.distinct(); len(ids) != 1 {
		t.Fatalf("webhook ids = %v", ids)
	}
}

func natsURL(t *testing.T) string {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoSigs: true, NoLog: true})
	if err != nil {
		t.Skipf("embedded nats-server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(5 * time.Second) {
		srv.Shutdown()
		t.Skip("embedded nats-server not ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	return srv.ClientURL()
}

// The whole path on an embedded broker: the consumer processes an event and dies before it acknowledges it, the
// message is parked, and an operator replays it. The open is logged once and the webhook keeps its event id.
func TestReplayAfterACrashLogsOnceAndKeepsTheWebhookID(t *testing.T) {
	url := natsURL(t)
	bus, err := eventbus.NewNATS(eventbus.NATSConfig{URL: url, StreamName: "p6-test", SubjectPrefix: "p6-test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close() })

	r := newRig(true) // the crash also lost the processed mark
	var calls atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = bus.Subscribe(eventbus.WithDeadLetter(ctx, eventbus.DeadLetterPolicy{MaxAttempts: 1}), []string{events.TopicTrackingEvents}, "p6", func(c context.Context, m eventbus.Message) error {
			err := r.tc.receive(c, m)
			if calls.Add(1) == 1 {
				return errors.New("process died before the acknowledgement")
			}
			return err
		})
	}()
	t.Cleanup(func() { cancel(); <-done })

	payload, _ := json.Marshal(r.open(uuid.NewString()))
	// Wait for the subscription to exist before publishing, so the first delivery is the one that "crashes".
	time.Sleep(500 * time.Millisecond)
	if err := bus.Publish(context.Background(), events.TopicTrackingEvents, r.task.String(), payload); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the message to be parked", func() bool {
		st, err := bus.DeadLetterStats(context.Background())
		return err == nil && st.Stored == 1
	})

	consumer := consumerName(t, url, "p6-test")
	grant, err := bus.GrantReplay(context.Background(), eventbus.GrantRequest{GrantedBy: "test", Reason: "p6 regression", Consumer: consumer, MaxRecords: 5, TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	res, err := bus.ReplayDeadLetters(context.Background(), eventbus.ReplayFilter{}, eventbus.ReplayOptions{Actor: "test", GrantID: grant.ID})
	if err != nil || res.Replayed != 1 {
		t.Fatalf("replay = %+v, %v", res, err)
	}
	waitFor(t, "the replayed delivery", func() bool { return calls.Load() >= 2 })

	if n := r.opens.count(); n != 1 {
		t.Fatalf("%d opens logged after a crash and a replay, want 1", n)
	}
	ids := r.adv.distinct()
	total := 0
	for _, c := range ids {
		total += c
	}
	if len(ids) != 1 || total != 2 {
		t.Fatalf("webhook emissions = %v, want the same id emitted by both processings", ids)
	}
	// A second run does nothing more.
	again, err := bus.ReplayDeadLetters(context.Background(), eventbus.ReplayFilter{}, eventbus.ReplayOptions{Actor: "test", GrantID: grant.ID})
	if err != nil || again.Replayed != 0 || again.SkippedDone != 1 {
		t.Fatalf("second replay = %+v, %v", again, err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// consumerName is the durable the bus created, read from the broker instead of re-deriving its naming.
func consumerName(t *testing.T, url, stream string) string {
	t.Helper()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	s, err := js.Stream(context.Background(), stream)
	if err != nil {
		t.Fatal(err)
	}
	names := s.ListConsumers(context.Background())
	for ci := range names.Info() {
		return ci.Name
	}
	t.Fatal("no consumer on the stream")
	return ""
}
