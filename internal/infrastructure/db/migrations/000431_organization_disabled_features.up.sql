ALTER TABLE organizations ADD COLUMN IF NOT EXISTS disabled_features text[] NOT NULL DEFAULT '{}';
