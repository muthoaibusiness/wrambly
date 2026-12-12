-- Alone in its file for CONCURRENTLY. One logged click per tracking event, so a redelivered or replayed event cannot log a second.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_email_link_clicks_event_key
    ON public.email_link_clicks (task_id, event_key) WHERE event_key IS NOT NULL;
