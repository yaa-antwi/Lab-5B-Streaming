-- SCOREBOARD RECEIPT: read-only discovery and investigation queries.
-- Run from the Module 5B project root with psql inside the db container.
-- The application uses equivalent parameterised queries in scoreboard_receipt.py.

\set ON_ERROR_STOP on

-- 1. Discover every category currently published by the live scoreboard.
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT DISTINCT category
FROM streaming.live_scoreboard
ORDER BY category;
COMMIT;

-- 2. Discover available UTC minutes for one selected category.
-- Set receipt_category before running this section.
-- \set receipt_category 'phones and accessories'
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL TIME ZONE 'UTC';
SELECT minute_start
FROM streaming.live_scoreboard
WHERE category = :'receipt_category'
ORDER BY minute_start DESC;
COMMIT;

-- 3. Reconstruct one selected category-minute independently.
-- Set receipt_minute as a timezone-aware timestamp.
-- \set receipt_minute '2026-12-19 23:08:00+00'
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL TIME ZONE 'UTC';
WITH selected AS (
    SELECT
        :'receipt_category'::text AS category,
        date_trunc('minute', :'receipt_minute'::timestamptz, 'UTC') AS minute_start
),
expected AS (
    SELECT
        v.minute_start AS minute_start,
        v.category AS category,
        count(*) FILTER (WHERE v.event_type = 'view') AS views,
        count(*) FILTER (WHERE v.event_type = 'add_to_cart') AS cart_adds,
        count(*) FILTER (WHERE v.event_type = 'purchase') AS purchases,
        count(*) AS accepted_events,
        count(DISTINCT v.event_id) AS unique_events
    FROM streaming.valid_events AS v
    CROSS JOIN selected AS s
    WHERE v.minute_start = s.minute_start
      AND v.category = s.category
    GROUP BY v.minute_start, v.category
),
actual AS (
    SELECT
        b.minute_start AS minute_start,
        b.category AS category,
        b.views AS views,
        b.cart_adds AS cart_adds,
        b.purchases AS purchases
    FROM streaming.live_scoreboard AS b
    CROSS JOIN selected AS s
    WHERE b.minute_start = s.minute_start
      AND b.category = s.category
)
SELECT
    s.category,
    s.minute_start,
    a.views AS published_views,
    coalesce(e.views, 0) AS reconstructed_views,
    a.cart_adds AS published_cart_adds,
    coalesce(e.cart_adds, 0) AS reconstructed_cart_adds,
    a.purchases AS published_purchases,
    coalesce(e.purchases, 0) AS reconstructed_purchases,
    coalesce(e.accepted_events, 0) AS accepted_events,
    CASE
        WHEN a.minute_start IS NOT NULL
         AND a.views = coalesce(e.views, 0)
         AND a.cart_adds = coalesce(e.cart_adds, 0)
         AND a.purchases = coalesce(e.purchases, 0)
        THEN 'PASS'
        ELSE 'FAIL'
    END AS receipt_status
FROM selected AS s
LEFT JOIN expected AS e
  ON e.minute_start = s.minute_start AND e.category = s.category
LEFT JOIN actual AS a
  ON a.minute_start = s.minute_start AND a.category = s.category;
COMMIT;

-- 4. Trace accepted source-file contributions for the same selection.
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT
    r.source_file,
    count(*) AS accepted_events,
    count(*) FILTER (WHERE r.event_type = 'view') AS views,
    count(*) FILTER (WHERE r.event_type = 'add_to_cart') AS cart_adds,
    count(*) FILTER (WHERE r.event_type = 'purchase') AS purchases
FROM streaming.raw_events AS r
WHERE r.event_status = 'accepted'
  AND r.category = :'receipt_category'
  AND r.event_ts >= date_trunc('minute', :'receipt_minute'::timestamptz, 'UTC')
  AND r.event_ts < date_trunc('minute', :'receipt_minute'::timestamptz, 'UTC') + interval '1 minute'
GROUP BY r.source_file
ORDER BY r.source_file;
COMMIT;
