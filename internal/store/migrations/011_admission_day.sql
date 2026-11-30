CREATE FUNCTION guard_admission_day() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM close_days
    WHERE run_id = NEW.run_id AND day = NEW.close_day AND state <> 'OPEN') THEN
    RAISE EXCEPTION 'authorization day is closed' USING ERRCODE = '55000';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER admission_day_open BEFORE INSERT ON authorizations
  FOR EACH ROW EXECUTE FUNCTION guard_admission_day();
