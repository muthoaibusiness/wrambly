-- Per-campaign send switch. true keeps every existing campaign sending as before; new campaigns are created with false by the application.
ALTER TABLE campaigns ADD COLUMN IF NOT EXISTS sending_enabled boolean NOT NULL DEFAULT true;
