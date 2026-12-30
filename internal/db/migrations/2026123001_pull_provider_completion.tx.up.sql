ALTER TABLE storage_pull_attempts ADD COLUMN IF NOT EXISTS provider_completed_at timestamptz;
