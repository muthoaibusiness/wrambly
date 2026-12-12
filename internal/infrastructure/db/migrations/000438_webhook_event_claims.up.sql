-- Which durable webhook event ids a process has already sent to the sinks, so a redelivered event reaches them once
-- and the claim survives a restart. Additive: the previous release claims in Redis and does not read this table.
CREATE TABLE IF NOT EXISTS public.webhook_event_claims (
    event_id        uuid        PRIMARY KEY,
    organization_id uuid        NOT NULL,
    claimed_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_webhook_event_claims_claimed_at ON public.webhook_event_claims (claimed_at);
