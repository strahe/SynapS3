DO $$
BEGIN
  RAISE EXCEPTION 'empty object versions cannot be rolled back';
END $$;
