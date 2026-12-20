-- SCOREBOARD RECEIPT
--
-- Read one category and UTC reporting minute.
-- Execute through scoreboard_receipt.py using bound parameters.
--
-- All selected data is read within one PostgreSQL statement,
-- giving the receipt a consistent database snapshot.

WITH selected AS (

    SELECT
        %(category)s::text AS category,

        date_trunc(
            'minute',
            %(minute)s::timestamptz,
            'UTC'
        ) AS minute_start

),

-- Independently reconstruct published counts from valid events.

expected AS (

    SELECT
        COUNT(*) FILTER (
            WHERE v.event_type = 'view'
        ) AS reconstructed_views,

        COUNT(*) FILTER (
            WHERE v.event_type = 'add_to_cart'
        ) AS reconstructed_cart_adds,

        COUNT(*) FILTER (
            WHERE v.event_type = 'purchase'
        ) AS reconstructed_purchases,

        COUNT(*) AS accepted_events,

        COUNT(
            DISTINCT v.event_id
        ) AS unique_events

    FROM streaming.valid_events AS v

    CROSS JOIN selected AS s

    WHERE v.category = s.category
      AND v.minute_start = s.minute_start

),

-- Read the published scoreboard for the same selection.

published AS (

    SELECT
        b.minute_start,
        b.views,
        b.cart_adds,
        b.purchases,
        b.updated_at

    FROM streaming.live_scoreboard AS b

    CROSS JOIN selected AS s

    WHERE b.category = s.category
      AND b.minute_start = s.minute_start

),

-- Retrieve the approved event-level evidence.

selected_events AS (

    SELECT
        r.event_id,
        r.event_ts,
        r.event_type,
        r.product_id,
        r.event_status,
        r.source_file,
        r.source_line,
        r.is_late,
        r.payload_hash

    FROM streaming.receipt_events AS r

    CROSS JOIN selected AS s

    WHERE r.category = s.category
      AND r.event_ts >= s.minute_start
      AND r.event_ts < s.minute_start + INTERVAL '1 minute'

),

accepted AS (

    SELECT
        event_id,
        event_ts,
        event_type,
        product_id,
        source_file,
        source_line,
        is_late

    FROM selected_events

    WHERE event_status = 'accepted'

),

-- Attribute accepted activity to its contributing source files.

source_summary AS (

    SELECT
        source_file,

        COUNT(*) AS accepted_events,

        COUNT(*) FILTER (
            WHERE event_type = 'view'
        ) AS views,

        COUNT(*) FILTER (
            WHERE event_type = 'add_to_cart'
        ) AS cart_adds,

        COUNT(*) FILTER (
            WHERE event_type = 'purchase'
        ) AS purchases

    FROM accepted

    GROUP BY source_file

),

-- Disputed versions remain visible for investigation,
-- but do not contribute to accepted activity.

conflicts AS (

    SELECT
        event_id,
        event_ts,
        source_file,
        source_line,
        payload_hash

    FROM selected_events

    WHERE event_status = 'conflicting'

),

-- Reconcile event identities and contributing files.

event_totals AS (

    SELECT
        COUNT(*) AS raw_accepted_events,

        COUNT(
            DISTINCT event_id
        ) AS raw_unique_events

    FROM accepted

),

file_totals AS (

    SELECT
        COUNT(*) AS contributing_files,

        COALESCE(
            SUM(accepted_events),
            0
        ) AS source_file_events

    FROM source_summary

),

receipt AS (

    SELECT
        s.category,
        s.minute_start,

        p.updated_at AS scoreboard_updated_at,

        p.minute_start IS NOT NULL
            AS scoreboard_exists,

        p.views AS published_views,
        p.cart_adds AS published_cart_adds,
        p.purchases AS published_purchases,

        e.reconstructed_views,
        e.reconstructed_cart_adds,
        e.reconstructed_purchases,

        e.accepted_events,
        e.unique_events,

        t.raw_accepted_events,
        t.raw_unique_events,

        f.source_file_events,
        f.contributing_files

    FROM selected AS s

    CROSS JOIN expected AS e
    CROSS JOIN event_totals AS t
    CROSS JOIN file_totals AS f

    LEFT JOIN published AS p
        ON TRUE

)

SELECT jsonb_build_object(

    'receipt',

    (
        SELECT to_jsonb(r)
        FROM receipt AS r
    ),

    'sources',

    (
        SELECT COALESCE(
            jsonb_agg(
                to_jsonb(s)
                ORDER BY s.source_file
            ),
            '[]'::jsonb
        )
        FROM source_summary AS s
    ),

    'events',

    (
        SELECT COALESCE(
            jsonb_agg(
                to_jsonb(a)
                ORDER BY
                    a.source_file,
                    a.source_line
            ),
            '[]'::jsonb
        )
        FROM accepted AS a
    ),

    'conflicts',

    (
        SELECT COALESCE(
            jsonb_agg(
                to_jsonb(c)
                ORDER BY
                    c.event_id,
                    c.source_file,
                    c.source_line
            ),
            '[]'::jsonb
        )
        FROM conflicts AS c
    ),

    'batch_totals',

    (
        SELECT to_jsonb(b)
        FROM streaming.receipt_batch_totals AS b
    ),

    'quarantine_totals',

    (
        SELECT COALESCE(
            jsonb_agg(
                to_jsonb(q)
                ORDER BY q.reason_code
            ),
            '[]'::jsonb
        )
        FROM streaming.receipt_quarantine_totals AS q
    )

) AS scoreboard_receipt;