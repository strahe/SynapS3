DO $$
BEGIN
  RAISE EXCEPTION 'deployment identity cache binding cannot be rolled back';
END $$;
