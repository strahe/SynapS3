ALTER TABLE deployment_identity ADD COLUMN IF NOT EXISTS cache_id text NOT NULL DEFAULT gen_random_uuid()::text;
ALTER TABLE deployment_identity ALTER COLUMN cache_id DROP DEFAULT;
ALTER TABLE deployment_identity ADD COLUMN IF NOT EXISTS cache_bound_at timestamptz;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'deployment_identity'::regclass
      AND conname = 'chk_deployment_identity_cache_id'
  ) THEN
    ALTER TABLE deployment_identity ADD CONSTRAINT chk_deployment_identity_cache_id
      CHECK (cache_id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$');
  END IF;
END $$;
