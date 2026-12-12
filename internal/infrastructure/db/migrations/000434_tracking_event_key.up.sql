-- Identity of the tracking event a logged open or click came from. Nullable and
-- unindexed here: rows written before this carry none, and the previous release
-- keeps inserting without it. The unique indexes follow in their own files.
ALTER TABLE public.email_opens ADD COLUMN IF NOT EXISTS event_key text;
ALTER TABLE public.email_link_clicks ADD COLUMN IF NOT EXISTS event_key text;
