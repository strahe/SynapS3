DO $$
BEGIN
  RAISE EXCEPTION 'bucket encryption cannot be rolled back';
END $$;
