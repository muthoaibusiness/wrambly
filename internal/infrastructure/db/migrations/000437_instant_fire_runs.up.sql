-- Execution ledger of instant automation fires: one row per claimed (campaign, contact, step, event kind),
-- written in the same statement as the claim. Additive: the previous release claims without writing it.
CREATE TABLE IF NOT EXISTS public.instant_fire_runs (
    campaign_id     uuid        NOT NULL REFERENCES public.campaigns (id) ON DELETE CASCADE,
    contact_id      uuid        NOT NULL,
    sequence_id     uuid        NOT NULL,
    event_kind      text        NOT NULL,
    organization_id uuid,
    state           text        NOT NULL DEFAULT 'accepted' CHECK (state IN ('accepted', 'running', 'succeeded', 'failed')),
    failed_stage    text,
    error_class     text,
    nodes_run       integer     NOT NULL DEFAULT 0,
    nodes_failed    integer     NOT NULL DEFAULT 0,
    accepted_at     timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    finished_at     timestamptz,
    PRIMARY KEY (campaign_id, contact_id, sequence_id, event_kind)
);

CREATE INDEX IF NOT EXISTS idx_instant_fire_runs_open ON public.instant_fire_runs (accepted_at) WHERE state IN ('accepted', 'running');
CREATE INDEX IF NOT EXISTS idx_instant_fire_runs_failed ON public.instant_fire_runs (finished_at DESC) WHERE state = 'failed';
