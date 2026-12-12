package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/warmbly/warmbly/internal/infrastructure/eventbus"
)

// Dead letters are broker state, so these commands talk to NATS and never to Postgres. A replay republishes mail
// events to a live consumer: it needs a grant naming who allowed it, and every step lands in the append-only audit.

func runEvents(ctx context.Context, args []string) error {
	if len(args) == 0 {
		eventsUsage(os.Stderr)
		return errors.New("`events` needs a subcommand. Pick one from the list above.")
	}
	switch args[0] {
	case "help", "-h", "--help":
		eventsUsage(os.Stdout)
		return nil
	case "dlq":
		return runEventsDLQ(ctx, args[1:])
	case "replay-grant":
		return runEventsGrant(ctx, args[1:])
	case "replay":
		return runEventsReplay(ctx, args[1:])
	}
	eventsUsage(os.Stderr)
	return fmt.Errorf("unknown subcommand `events %s`. Pick one from the list above.", args[0])
}

func eventsUsage(w *os.File) {
	fmt.Fprint(w, "Inspect and replay the dead-letter queue of the NATS event bus.\n\nUsage:\n  warmblyctl events <subcommand> [flags]\n\nSubcommands:\n")
	for _, c := range commands {
		if !strings.HasPrefix(c.name, "events ") {
			continue
		}
		fmt.Fprintf(w, "  %-14s %s\n    %s\n", strings.TrimPrefix(c.name, "events "), c.summary, c.example)
	}
}

// natsBus opens the configured bus and refuses anything that is not a plain NATS bus.
func natsBus() (*eventbus.NATSBus, error) {
	if p := os.Getenv("EVENTBUS_PROVIDER"); p != "nats" {
		return nil, errors.New("the dead-letter queue exists on the NATS event bus only. Set EVENTBUS_PROVIDER=nats.")
	}
	bus, err := eventbus.FromEnv("", nil)
	if err != nil {
		return nil, err
	}
	n, ok := bus.(*eventbus.NATSBus)
	if !ok {
		_ = bus.Close()
		return nil, errors.New("the dead-letter queue is not available while EVENTBUS_READ_BOTH is set. Finish the bus migration first.")
	}
	return n, nil
}

func runEventsDLQ(ctx context.Context, args []string) error {
	fs := newFlagSet("events dlq")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := noExtraArgs(fs); err != nil {
		return err
	}
	bus, err := natsBus()
	if err != nil {
		return err
	}
	defer func() { _ = bus.Close() }()
	st, err := bus.DeadLetterStats(ctx)
	if err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(st)
	}
	fmt.Printf("Dead letters held: %d\nMarked replayed:   %d\n", st.Stored, st.Replayed)
	return nil
}

func runEventsGrant(ctx context.Context, args []string) error {
	fs := newFlagSet("events replay-grant")
	actor := fs.String("actor", "", "who is granting the replay (recorded in the audit)")
	reason := fs.String("reason", "", "why the replay is needed (recorded in the audit)")
	consumer := fs.String("consumer", "", "the consumer whose dead letters may be replayed")
	id := fs.String("id", "", "one dead letter id, instead of a consumer")
	maxRecords := fs.Int("max", 100, "most records this grant allows (1 to 1000)")
	ttl := fs.Duration("ttl", time.Hour, "how long the grant lasts (at most 24h)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := noExtraArgs(fs); err != nil {
		return err
	}
	bus, err := natsBus()
	if err != nil {
		return err
	}
	defer func() { _ = bus.Close() }()
	g, err := bus.GrantReplay(ctx, eventbus.GrantRequest{GrantedBy: *actor, Reason: *reason, Consumer: *consumer, DeadLetterID: *id, MaxRecords: *maxRecords, TTL: *ttl})
	if err != nil {
		return err
	}
	fmt.Printf("Grant %s allows %d records until %s.\n", g.ID, g.MaxRecords, g.ExpiresAt.Format(time.RFC3339))
	return nil
}

func runEventsReplay(ctx context.Context, args []string) error {
	fs := newFlagSet("events replay")
	actor := fs.String("actor", "", "who is running the replay (recorded in the audit)")
	grant := fs.String("grant", "", "grant id from `events replay-grant`; omit with --dry-run")
	consumer := fs.String("consumer", "", "only dead letters of this consumer")
	id := fs.String("id", "", "only this dead letter id")
	limit := fs.Int("limit", 100, "most records to act on in this run (refusals count)")
	after := fs.Uint64("after-seq", 0, "resume after this dead-letter sequence")
	dry := fs.Bool("dry-run", false, "count what would be replayed and change nothing")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := noExtraArgs(fs); err != nil {
		return err
	}
	if !*dry && *grant == "" {
		return errors.New("a replay needs --grant. Create one with `warmblyctl events replay-grant`, or pass --dry-run.")
	}
	bus, err := natsBus()
	if err != nil {
		return err
	}
	defer func() { _ = bus.Close() }()
	res, err := bus.ReplayDeadLetters(ctx, eventbus.ReplayFilter{Consumer: *consumer, DeadLetterID: *id},
		eventbus.ReplayOptions{Actor: *actor, GrantID: *grant, Limit: *limit, AfterSeq: *after, DryRun: *dry})
	if err != nil {
		return err
	}
	verb := "Replayed"
	n := res.Replayed
	if *dry {
		verb, n = "Would replay", res.WouldReplay
	}
	fmt.Printf("%s %d. Scanned %d, already done %d, leased %d, failed %d.\n", verb, n, res.Scanned, res.SkippedDone, res.SkippedLeased, res.Failed)
	fmt.Printf("Refused: not allowed %d, source gone %d, source differs %d, generation %d, grant %d.\n",
		res.SkippedNotAllowed, res.SkippedSourceGone, res.SkippedSourceMismatch, res.SkippedGeneration, res.SkippedGrant)
	if res.RunID != "" {
		fmt.Printf("Run %s, last sequence %d.\n", res.RunID, res.LastSeq)
	}
	return nil
}
