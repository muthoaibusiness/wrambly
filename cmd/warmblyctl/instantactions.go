package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
)

func runInstantActions(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprint(os.Stdout, "Instant automation fires: what ran when an open, click or reply triggered an action chain.\n\nUsage:\n  warmblyctl instant-actions list [--state failed] [--org ID|EMAIL] [--campaign ID] [--since 24h] [--limit 50] [--json]\n\nStates: accepted, running, succeeded, failed. A failed fire is never retried.\n")
		return nil
	}
	if args[0] != "list" {
		return fmt.Errorf("unknown subcommand `instant-actions %s`. Use `list`.", args[0])
	}
	fs := newFlagSet("instant-actions list")
	state := fs.String("state", "", "accepted, running, succeeded or failed; empty for all")
	org := fs.String("org", "", "organization id, or the owner's email address")
	campaign := fs.String("campaign", "", "campaign id")
	since := fs.Duration("since", 24*time.Hour, "how far back to look")
	limit := fs.Int("limit", 50, "most fires to show")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if err := noExtraArgs(fs); err != nil {
		return err
	}
	switch *state {
	case "", "accepted", "running", "succeeded", "failed":
	default:
		return fmt.Errorf("--state must be accepted, running, succeeded or failed, not %q", *state)
	}
	if *limit < 1 || *limit > 1000 {
		return errors.New("--limit must be between 1 and 1000")
	}

	c, err := connect(ctx)
	if err != nil {
		return err
	}
	defer c.close()

	var orgID, campaignID *uuid.UUID
	if strings.TrimSpace(*org) != "" {
		id, err := resolveOrgID(ctx, c, *org)
		if err != nil {
			return err
		}
		orgID = &id
	}
	if strings.TrimSpace(*campaign) != "" {
		id, err := uuid.Parse(*campaign)
		if err != nil {
			return errors.New("--campaign must be a campaign id")
		}
		campaignID = &id
	}

	rows, err := c.db.Pool.Query(ctx, `
		SELECT campaign_id, contact_id, event_kind, state, COALESCE(failed_stage, ''), COALESCE(error_class, ''),
		       nodes_run, nodes_failed, accepted_at, finished_at
		FROM instant_fire_runs
		WHERE accepted_at >= $1
		  AND ($2 = '' OR state = $2)
		  AND ($3::uuid IS NULL OR organization_id = $3)
		  AND ($4::uuid IS NULL OR campaign_id = $4)
		ORDER BY accepted_at DESC LIMIT $5`, time.Now().Add(-*since), *state, orgID, campaignID, *limit)
	if err != nil {
		return fmt.Errorf("could not read the instant fire ledger: %w", err)
	}
	defer rows.Close()

	type fire struct {
		CampaignID  uuid.UUID  `json:"campaign_id"`
		ContactID   uuid.UUID  `json:"contact_id"`
		Trigger     string     `json:"trigger"`
		State       string     `json:"state"`
		FailedStage string     `json:"failed_stage,omitempty"`
		ErrorClass  string     `json:"error_class,omitempty"`
		NodesRun    int        `json:"nodes_run"`
		NodesFailed int        `json:"nodes_failed"`
		AcceptedAt  time.Time  `json:"accepted_at"`
		FinishedAt  *time.Time `json:"finished_at,omitempty"`
	}
	var out []fire
	for rows.Next() {
		var f fire
		if err := rows.Scan(&f.CampaignID, &f.ContactID, &f.Trigger, &f.State, &f.FailedStage, &f.ErrorClass, &f.NodesRun, &f.NodesFailed, &f.AcceptedAt, &f.FinishedAt); err != nil {
			return err
		}
		out = append(out, f)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ACCEPTED\tSTATE\tTRIGGER\tSTAGE\tCLASS\tNODES\tCAMPAIGN\tCONTACT")
	for _, f := range out {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d/%d failed\t%s\t%s\n", f.AcceptedAt.Format("2006-01-02 15:04:05"), f.State, f.Trigger, f.FailedStage, f.ErrorClass, f.NodesRun, f.NodesFailed, f.CampaignID, f.ContactID)
	}
	return tw.Flush()
}
