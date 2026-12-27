'use strict';

// Exact sliding windows: complete hours come from kept sums; read only the one
// partial hour's narrow boundary contributions. No query walks raw retained history.
const HOUR_MS = 60 * 60 * 1000;
const hourStart = ms => Math.floor(ms / HOUR_MS) * HOUR_MS;

function eventWindow(cutoff) {
    const edgeEnd = hourStart(cutoff) + HOUR_MS;
    return [edgeEnd, cutoff, edgeEnd];
}

const EVENT_WINDOW = `
    SELECT event_type, visibility, n, last_received_at AS last
      FROM event_health_hour WHERE hour_start >= ?
    UNION ALL
    SELECT event_type, visibility, n, received_at AS last
      FROM event_health_edge WHERE received_at > ? AND received_at < ?`;

async function eventCount(db, cutoff) {
    return await db.prepare(`SELECT coalesce(sum(n), 0) AS n FROM (${EVENT_WINDOW}) AS hours`).get(...eventWindow(cutoff));
}

async function eventTypes(db, cutoff) {
    return await db.prepare(`
        SELECT event_type, visibility, sum(n) AS n, max(last) AS last
          FROM (${EVENT_WINDOW}) AS hours GROUP BY 1, 2`).all(...eventWindow(cutoff));
}

// The latest delivery is ordered by its creation time, then sequence and event id,
// not the time of a late answer. The newest hourly row supplies that exact status.
async function failingSubscriptions(db, cutoff, limit) {
    const start = hourStart(cutoff), next = start + HOUR_MS;
    const rows = await db.prepare(`
        SELECT s.id, s.consumer AS owner, l.last_status
          FROM subscriptions s
          JOIN LATERAL (
              SELECT h.last_created_at, h.last_status
                FROM delivery_health_hour h
               WHERE h.subscription_id = s.id AND h.hour_start >= ? AND h.n > 0
               ORDER BY h.hour_start DESC LIMIT 1
          ) l ON true
         WHERE s.project_id IS NULL AND s.consumer NOT LIKE 'app:%'
           AND l.last_created_at >= ? AND l.last_status BETWEEN 400 AND 499
           AND NOT EXISTS (
               SELECT 1 FROM delivery_health_hour h WHERE h.subscription_id = s.id
                 AND h.hour_start >= ? AND h.n <> h.n4xx
           )
           AND NOT EXISTS (
               SELECT 1 FROM delivery_health_edge e WHERE e.subscription_id = s.id
                 AND e.created_at >= ? AND e.created_at < ?
                 AND coalesce(e.last_status, 0) NOT BETWEEN 400 AND 499
           )
           AND (
               EXISTS (SELECT 1 FROM delivery_health_hour h WHERE h.subscription_id = s.id
                   AND h.hour_start < ? AND h.n4xx > 0)
               OR EXISTS (SELECT 1 FROM delivery_health_edge e WHERE e.subscription_id = s.id
                   AND e.created_at >= ? AND e.created_at < ? AND e.last_status BETWEEN 400 AND 499)
           )
         ORDER BY s.id LIMIT ?`).all(start, cutoff, next, cutoff, next, start, start, cutoff, limit);
    return rows.map(row => ({ id: String(row.id), owner: String(row.owner), last_status: row.last_status == null ? null : Number(row.last_status) }));
}

module.exports = { eventCount, eventTypes, failingSubscriptions };
