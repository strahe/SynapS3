DO $$
BEGIN
  RAISE EXCEPTION 'pull provider completion cannot be rolled back';
END $$;
