ALTER TABLE buckets ADD COLUMN IF NOT EXISTS encryption_group_key_id text;
ALTER TABLE buckets ADD COLUMN IF NOT EXISTS encryption_commitment text;

ALTER TABLE storage_contents ADD COLUMN IF NOT EXISTS plaintext_checksum text;
ALTER TABLE storage_contents ADD COLUMN IF NOT EXISTS plaintext_size bigint;
ALTER TABLE storage_contents ADD COLUMN IF NOT EXISTS object_size bigint
  GENERATED ALWAYS AS (COALESCE(plaintext_size, content_size)) STORED;
ALTER TABLE object_cache ADD COLUMN IF NOT EXISTS lost_on_takeover boolean NOT NULL DEFAULT false
  CONSTRAINT chk_cache_takeover_loss CHECK (NOT lost_on_takeover OR NOT in_cache);

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'buckets'::regclass
      AND conname = 'chk_buckets_encryption'
  ) THEN
    ALTER TABLE buckets ADD CONSTRAINT chk_buckets_encryption CHECK (
      (encryption_group_key_id IS NULL AND encryption_commitment IS NULL) OR
      (encryption_group_key_id IS NOT NULL AND encryption_commitment IS NOT NULL AND
        encryption_group_key_id ~ '^0x[0-9a-f]{32}$' AND encryption_commitment ~ '^v2\.[0-9a-f]{32}$')
    );
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'storage_contents'::regclass
      AND conname = 'chk_storage_contents_encryption'
  ) THEN
    ALTER TABLE storage_contents ADD CONSTRAINT chk_storage_contents_encryption CHECK (
      (plaintext_checksum IS NULL AND plaintext_size IS NULL) OR
      (plaintext_checksum IS NOT NULL AND plaintext_size IS NOT NULL AND
        plaintext_checksum ~ '^[0-9a-f]{64}$' AND plaintext_size >= 0 AND plaintext_size < content_size)
    );
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'storage_contents'::regclass
      AND conname = 'uq_storage_contents_object_addr'
  ) THEN
    ALTER TABLE storage_contents ADD CONSTRAINT uq_storage_contents_object_addr UNIQUE (id, bucket_id, object_size);
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'object_versions'::regclass
      AND conname = 'fk_object_versions_content'
  ) THEN
    ALTER TABLE object_versions ADD CONSTRAINT fk_object_versions_content
      FOREIGN KEY (content_id, bucket_id, size) REFERENCES storage_contents (id, bucket_id, object_size)
      ON UPDATE RESTRICT ON DELETE RESTRICT;
  END IF;
END $$;

ALTER TABLE object_versions DROP CONSTRAINT IF EXISTS object_versions_content_id_bucket_id_size_fkey;
