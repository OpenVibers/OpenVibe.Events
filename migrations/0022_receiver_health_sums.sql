-- phase: expand
-- Transactional monitoring sums. Install and backfill in one transaction so a row cannot
-- fall between the initial snapshot and the triggers. Keep only counts/times/status;
-- raw event payloads, actors and subjects never enter the monitoring tables.
LOCK TABLE events, deliveries IN SHARE ROW EXCLUSIVE MODE;

CREATE FUNCTION events_health_hour(at_ms bigint) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT at_ms - ((at_ms % 3600000 + 3600000) % 3600000)
$$;

CREATE TABLE event_health_hour (
    event_type text COLLATE "C" NOT NULL,
    visibility text COLLATE "C" NOT NULL,
    hour_start bigint NOT NULL,
    n bigint NOT NULL CHECK (n >= 0),
    last_received_at bigint NOT NULL,
    PRIMARY KEY (event_type, visibility, hour_start)
);
CREATE INDEX idx_event_health_hour_time ON event_health_hour (hour_start);

-- Exact timestamp counts for the one partial hour in a sliding window. They deliberately
-- survive raw retention just like the hourly totals, without storing any event identifier.
CREATE TABLE event_health_edge (
    event_type text COLLATE "C" NOT NULL,
    visibility text COLLATE "C" NOT NULL,
    received_at bigint NOT NULL,
    n bigint NOT NULL CHECK (n >= 0),
    PRIMARY KEY (event_type, visibility, received_at)
);
CREATE INDEX idx_event_health_edge_time ON event_health_edge (received_at);

INSERT INTO event_health_edge
    SELECT event_type, visibility, received_at, count(*) FROM events GROUP BY 1,2,3;
INSERT INTO event_health_hour
    SELECT event_type, visibility, events_health_hour(received_at), sum(n), max(received_at)
    FROM event_health_edge GROUP BY 1,2,3;

CREATE FUNCTION events_health_event_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    -- Events are append-only except for tombstones. If a timestamp/type/visibility is
    -- corrected, move its contribution instead of counting it twice.
    IF TG_OP = 'UPDATE' THEN
        IF (OLD.event_type, OLD.visibility, OLD.received_at) IS NOT DISTINCT FROM
           (NEW.event_type, NEW.visibility, NEW.received_at) THEN RETURN NEW; END IF;
        UPDATE event_health_edge SET n = n - 1
          WHERE (event_type, visibility, received_at) = (OLD.event_type, OLD.visibility, OLD.received_at);
        DELETE FROM event_health_edge
          WHERE (event_type, visibility, received_at) = (OLD.event_type, OLD.visibility, OLD.received_at) AND n = 0;
        UPDATE event_health_hour SET n = n - 1
          WHERE (event_type, visibility, hour_start) = (OLD.event_type, OLD.visibility, events_health_hour(OLD.received_at));
        DELETE FROM event_health_hour
          WHERE (event_type, visibility, hour_start) = (OLD.event_type, OLD.visibility, events_health_hour(OLD.received_at)) AND n = 0;
        UPDATE event_health_hour h SET last_received_at = (
            SELECT e.received_at FROM event_health_edge e
            WHERE e.event_type = h.event_type AND e.visibility = h.visibility
              AND e.received_at >= h.hour_start AND e.received_at < h.hour_start + 3600000
            ORDER BY e.received_at DESC LIMIT 1)
          WHERE (h.event_type, h.visibility, h.hour_start) = (OLD.event_type, OLD.visibility, events_health_hour(OLD.received_at));
    END IF;
    INSERT INTO event_health_edge VALUES (NEW.event_type, NEW.visibility, NEW.received_at, 1)
      ON CONFLICT (event_type, visibility, received_at) DO UPDATE SET n = event_health_edge.n + 1;
    INSERT INTO event_health_hour VALUES (NEW.event_type, NEW.visibility, events_health_hour(NEW.received_at), 1, NEW.received_at)
      ON CONFLICT (event_type, visibility, hour_start) DO UPDATE
      SET n = event_health_hour.n + 1, last_received_at = greatest(event_health_hour.last_received_at, excluded.last_received_at);
    RETURN NEW;
END
$$;
-- Group a batch once (including imports) rather than rewriting the same hour for every row.
CREATE FUNCTION events_health_event_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO event_health_edge
      SELECT event_type, visibility, received_at, count(*) FROM health_new_events GROUP BY 1,2,3 ORDER BY 1,2,3
      ON CONFLICT (event_type, visibility, received_at) DO UPDATE SET n = event_health_edge.n + excluded.n;
    INSERT INTO event_health_hour
      SELECT event_type, visibility, events_health_hour(received_at), count(*), max(received_at)
      FROM health_new_events GROUP BY 1,2,3 ORDER BY 1,2,3
      ON CONFLICT (event_type, visibility, hour_start) DO UPDATE
      SET n = event_health_hour.n + excluded.n, last_received_at = greatest(event_health_hour.last_received_at, excluded.last_received_at);
    RETURN NULL;
END
$$;
CREATE TRIGGER events_health_event_insert AFTER INSERT ON events
    REFERENCING NEW TABLE AS health_new_events FOR EACH STATEMENT EXECUTE FUNCTION events_health_event_insert();
CREATE TRIGGER events_health_event_change
    AFTER UPDATE OF event_type, visibility, received_at ON events
    FOR EACH ROW EXECUTE FUNCTION events_health_event_change();

CREATE TABLE delivery_health_hour (
    subscription_id text COLLATE "C" NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
    hour_start bigint NOT NULL,
    n bigint NOT NULL CHECK (n >= 0),
    n2xx bigint NOT NULL CHECK (n2xx >= 0),
    n4xx bigint NOT NULL CHECK (n4xx >= 0),
    n5xx bigint NOT NULL CHECK (n5xx >= 0),
    no_answer bigint NOT NULL CHECK (no_answer >= 0),
    other_status bigint NOT NULL CHECK (other_status >= 0),
    last_created_at bigint,
    last_status bigint,
    last_status_at bigint,
    CHECK (n = n2xx + n4xx + n5xx + no_answer + other_status),
    PRIMARY KEY (subscription_id, hour_start)
);
CREATE INDEX idx_delivery_health_hour_refused ON delivery_health_hour (subscription_id, hour_start) WHERE n4xx > 0;
CREATE INDEX idx_delivery_health_hour_other ON delivery_health_hour (subscription_id, hour_start) WHERE n <> n4xx;

-- Narrow delivery contributions: the exact boundary hour, and the latest row in an
-- affected hour when a correction moves its newest delivery. They are retained independently
-- of raw deliveries (no event FK); deleting a subscription removes both its summary tables.
-- seq is the event's sequence in normal writes; event_id breaks any same-sequence tie exactly as before.
CREATE TABLE delivery_health_edge (
    subscription_id text COLLATE "C" NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
    created_at bigint NOT NULL,
    seq bigint NOT NULL,
    event_id text COLLATE "C" NOT NULL,
    last_status bigint,
    last_status_at bigint NOT NULL,
    PRIMARY KEY (subscription_id, created_at, seq, event_id)
);
CREATE INDEX idx_delivery_health_edge_refused ON delivery_health_edge (subscription_id, created_at) WHERE last_status BETWEEN 400 AND 499;
CREATE INDEX idx_delivery_health_edge_other ON delivery_health_edge (subscription_id, created_at) WHERE coalesce(last_status, 0) NOT BETWEEN 400 AND 499;

INSERT INTO delivery_health_edge
    SELECT subscription_id, created_at, seq, event_id, last_status, updated_at FROM deliveries;
INSERT INTO delivery_health_hour (subscription_id, hour_start, n, n2xx, n4xx, n5xx, no_answer, other_status)
    SELECT subscription_id, events_health_hour(created_at), count(*),
           count(*) FILTER (WHERE last_status BETWEEN 200 AND 299),
           count(*) FILTER (WHERE last_status BETWEEN 400 AND 499),
           count(*) FILTER (WHERE last_status BETWEEN 500 AND 599),
           count(*) FILTER (WHERE coalesce(last_status, 0) = 0),
           count(*) FILTER (WHERE coalesce(last_status, 0) <> 0
                            AND last_status NOT BETWEEN 200 AND 299
                            AND last_status NOT BETWEEN 400 AND 499
                            AND last_status NOT BETWEEN 500 AND 599)
      FROM delivery_health_edge GROUP BY 1,2;
UPDATE delivery_health_hour h SET (last_created_at, last_status, last_status_at) =
    (SELECT e.created_at, e.last_status, e.last_status_at FROM delivery_health_edge e
     WHERE e.subscription_id = h.subscription_id
       AND e.created_at >= h.hour_start AND e.created_at < h.hour_start + 3600000
     ORDER BY e.created_at DESC, e.seq DESC, e.event_id DESC LIMIT 1);

-- Status is the latest observed answer per delivery, not an attempt count. A retry
-- replaces its old contribution in the original creation hour; a null/0 is no answer.
CREATE FUNCTION events_health_delivery_adjust(sub text, hour_ms bigint, code bigint, delta bigint)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    good bigint := CASE WHEN code BETWEEN 200 AND 299 THEN delta ELSE 0 END;
    refused bigint := CASE WHEN code BETWEEN 400 AND 499 THEN delta ELSE 0 END;
    failed bigint := CASE WHEN code BETWEEN 500 AND 599 THEN delta ELSE 0 END;
    silent bigint := CASE WHEN coalesce(code, 0) = 0 THEN delta ELSE 0 END;
    other bigint := delta - good - refused - failed - silent;
BEGIN
    IF delta < 0 THEN
        UPDATE delivery_health_hour
          SET n = n + delta, n2xx = n2xx + good, n4xx = n4xx + refused,
              n5xx = n5xx + failed, no_answer = no_answer + silent, other_status = other_status + other
          WHERE subscription_id = sub AND hour_start = hour_ms;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing delivery health contribution'; END IF;
    ELSE
        INSERT INTO delivery_health_hour (subscription_id, hour_start, n, n2xx, n4xx, n5xx, no_answer, other_status)
          VALUES (sub, hour_ms, delta, good, refused, failed, silent, other)
          ON CONFLICT (subscription_id, hour_start) DO UPDATE
          SET n = delivery_health_hour.n + excluded.n, n2xx = delivery_health_hour.n2xx + excluded.n2xx,
              n4xx = delivery_health_hour.n4xx + excluded.n4xx, n5xx = delivery_health_hour.n5xx + excluded.n5xx,
              no_answer = delivery_health_hour.no_answer + excluded.no_answer,
              other_status = delivery_health_hour.other_status + excluded.other_status;
    END IF;
END
$$;

CREATE FUNCTION events_health_delivery_latest(sub text, hour_ms bigint) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM delivery_health_hour WHERE subscription_id = sub AND hour_start = hour_ms AND n = 0;
    -- One ordered, bounded index probe, never a scan of a subscription's period.
    UPDATE delivery_health_hour h SET (last_created_at, last_status, last_status_at) =
        (SELECT e.created_at, e.last_status, e.last_status_at FROM delivery_health_edge e
         WHERE e.subscription_id = sub AND e.created_at >= hour_ms AND e.created_at < hour_ms + 3600000
         ORDER BY e.created_at DESC, e.seq DESC, e.event_id DESC LIMIT 1)
      WHERE h.subscription_id = sub AND h.hour_start = hour_ms;
END
$$;

CREATE FUNCTION events_health_delivery_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    new_hour bigint := events_health_hour(NEW.created_at);
    old_hour bigint;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF (OLD.subscription_id, OLD.created_at, OLD.seq, OLD.event_id, OLD.last_status, OLD.updated_at)
            IS NOT DISTINCT FROM (NEW.subscription_id, NEW.created_at, NEW.seq, NEW.event_id, NEW.last_status, NEW.updated_at)
            THEN RETURN NEW; END IF;
        old_hour := events_health_hour(OLD.created_at);
        DELETE FROM delivery_health_edge WHERE (subscription_id, created_at, seq, event_id) =
            (OLD.subscription_id, OLD.created_at, OLD.seq, OLD.event_id);
        IF NOT FOUND THEN RAISE EXCEPTION 'missing delivery health edge'; END IF;
        PERFORM events_health_delivery_adjust(OLD.subscription_id, old_hour, OLD.last_status, -1);
    END IF;
    INSERT INTO delivery_health_edge VALUES (NEW.subscription_id, NEW.created_at, NEW.seq, NEW.event_id, NEW.last_status, NEW.updated_at);
    PERFORM events_health_delivery_adjust(NEW.subscription_id, new_hour, NEW.last_status, 1);
    IF TG_OP = 'UPDATE' AND (OLD.subscription_id, old_hour) IS DISTINCT FROM (NEW.subscription_id, new_hour) THEN
        PERFORM events_health_delivery_latest(OLD.subscription_id, old_hour);
    END IF;
    PERFORM events_health_delivery_latest(NEW.subscription_id, new_hour);
    RETURN NEW;
END
$$;
CREATE FUNCTION events_health_delivery_insert() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO delivery_health_edge
      SELECT subscription_id, created_at, seq, event_id, last_status, updated_at
      FROM health_new_deliveries ORDER BY 1,2,3,4;
    INSERT INTO delivery_health_hour (subscription_id, hour_start, n, n2xx, n4xx, n5xx, no_answer, other_status)
      SELECT subscription_id, events_health_hour(created_at), count(*),
             count(*) FILTER (WHERE last_status BETWEEN 200 AND 299),
             count(*) FILTER (WHERE last_status BETWEEN 400 AND 499),
             count(*) FILTER (WHERE last_status BETWEEN 500 AND 599),
             count(*) FILTER (WHERE coalesce(last_status, 0) = 0),
             count(*) FILTER (WHERE coalesce(last_status, 0) <> 0
                              AND last_status NOT BETWEEN 200 AND 299
                              AND last_status NOT BETWEEN 400 AND 499
                              AND last_status NOT BETWEEN 500 AND 599)
      FROM health_new_deliveries GROUP BY 1,2 ORDER BY 1,2
      ON CONFLICT (subscription_id, hour_start) DO UPDATE
      SET n = delivery_health_hour.n + excluded.n, n2xx = delivery_health_hour.n2xx + excluded.n2xx,
          n4xx = delivery_health_hour.n4xx + excluded.n4xx, n5xx = delivery_health_hour.n5xx + excluded.n5xx,
          no_answer = delivery_health_hour.no_answer + excluded.no_answer,
          other_status = delivery_health_hour.other_status + excluded.other_status;
    UPDATE delivery_health_hour h SET (last_created_at, last_status, last_status_at) =
        (SELECT e.created_at, e.last_status, e.last_status_at FROM delivery_health_edge e
         WHERE e.subscription_id = h.subscription_id AND e.created_at >= h.hour_start AND e.created_at < h.hour_start + 3600000
         ORDER BY e.created_at DESC, e.seq DESC, e.event_id DESC LIMIT 1)
      FROM (SELECT DISTINCT subscription_id, events_health_hour(created_at) AS hour_start FROM health_new_deliveries) touched
      WHERE (h.subscription_id, h.hour_start) = (touched.subscription_id, touched.hour_start);
    RETURN NULL;
END
$$;
CREATE TRIGGER events_health_delivery_insert AFTER INSERT ON deliveries
    REFERENCING NEW TABLE AS health_new_deliveries FOR EACH STATEMENT EXECUTE FUNCTION events_health_delivery_insert();
CREATE TRIGGER events_health_delivery_change
    AFTER UPDATE OF subscription_id, created_at, seq, event_id, last_status, updated_at ON deliveries
    FOR EACH ROW EXECUTE FUNCTION events_health_delivery_change();

-- No DELETE triggers: raw retention is not an event or delivery result being undone.
-- Both hour and boundary contributions survive retention; subscription removal cascades.
