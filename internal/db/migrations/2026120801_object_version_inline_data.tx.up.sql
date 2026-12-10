ALTER TABLE object_versions ADD COLUMN IF NOT EXISTS inline_data bytea;

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'object_versions'::regclass
      AND conname = 'chk_object_versions_shape'
  ) THEN
    ALTER TABLE object_versions ADD CONSTRAINT chk_object_versions_shape CHECK (
      (is_delete_marker = TRUE AND content_id IS NULL AND inline_data IS NULL AND size = 0 AND e_tag = '' AND content_type = '') OR
      (is_delete_marker = FALSE AND e_tag <> '' AND content_id IS NOT NULL AND inline_data IS NULL) OR
      (is_delete_marker = FALSE AND e_tag <> '' AND content_id IS NULL AND inline_data IS NOT NULL AND octet_length(inline_data) = size)
    );
  END IF;
END $$;

ALTER TABLE object_versions DROP CONSTRAINT IF EXISTS chk_object_versions_delete_marker_shape;
