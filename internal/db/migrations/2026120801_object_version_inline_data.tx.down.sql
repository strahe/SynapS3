DO $$
BEGIN
  RAISE EXCEPTION 'object version inline data cannot be rolled back';
END $$;
