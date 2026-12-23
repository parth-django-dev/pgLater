BEGIN;

CREATE FUNCTION pglater_notify_ready() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('pglater_' || md5(NEW.queue), '');
    RETURN NULL;
END;
$$;

CREATE TRIGGER pglater_ready
AFTER INSERT OR UPDATE OF status, run_at, queue ON jobs
FOR EACH ROW
WHEN (NEW.status = 'queued' AND NEW.run_at <= clock_timestamp())
EXECUTE FUNCTION pglater_notify_ready();

COMMIT;
