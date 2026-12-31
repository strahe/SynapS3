DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'object_versions'::regclass
      AND conname = 'chk_object_versions_shape'
  ) THEN
    ALTER TABLE object_versions ADD CONSTRAINT chk_object_versions_shape CHECK (
      (is_delete_marker AND content_id IS NULL AND size = 0 AND e_tag = '' AND content_type = '') OR
      (NOT is_delete_marker AND e_tag <> '' AND (
        (size = 0 AND content_id IS NULL) OR
        (size > 0 AND content_id IS NOT NULL)
      ))
    );
  END IF;
END $$;

ALTER TABLE object_versions DROP CONSTRAINT IF EXISTS chk_object_versions_delete_marker_shape;
