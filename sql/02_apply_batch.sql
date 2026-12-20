-- Module 5B: transactional application of shopper event micro-batches.
--
-- The caller must use one connection and one transaction for:
--   1. prepare_batch()
--   2. COPY into pg_temp.staging_events
--   3. apply_batch()
--   4. COMMIT
--
-- An error must cause the caller to roll back the transaction.

BEGIN;

SET LOCAL TIME ZONE 'UTC';
SET LOCAL lock_timeout = '10s';


-- Support conflict checks against previously quarantined event IDs.

CREATE INDEX IF NOT EXISTS quarantine_event_id_idx
    ON streaming.quarantine (event_id)
    WHERE event_id IS NOT NULL;


-- Store a fingerprint of each committed batch so a reused batch ID
-- cannot silently acknowledge different incoming data.
--
-- Install this before processing the first live batch.

ALTER TABLE streaming.processed_batches
    ADD COLUMN IF NOT EXISTS batch_hash bytea;

ALTER TABLE streaming.processed_batches
    ALTER COLUMN batch_hash SET NOT NULL;


-- 1. Prepare the temporary staging area.

CREATE OR REPLACE FUNCTION streaming.prepare_batch()
RETURNS void
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN

    CREATE TEMPORARY TABLE staging_events (
        source_file          text,
        source_content_hash  bytea,
        source_line          bigint,
        landed_at            timestamptz,

        raw_line             text,

        event_id             text,
        event_ts             timestamptz,
        session_id           text,
        customer_id          text,
        product_id           bigint,

        category_raw         text,
        category             text,

        event_type_raw       text,
        event_type           text,

        quantity             bigint,
        currency_raw         text,
        unit_price_ghs       numeric(20, 4),

        device               text,
        city                 text,
        ab_variant           text,

        structural_issue     text,
        reason_detail        text
    )
    ON COMMIT DROP;

END
$$;


-- 2. Apply one complete streaming micro-batch.

CREATE OR REPLACE FUNCTION streaming.apply_batch(
    p_query_id uuid,
    p_batch_id bigint,
    p_expected_rows bigint,
    p_late_after interval
)
RETURNS boolean
LANGUAGE plpgsql
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
SET timezone = 'UTC'
AS $$
DECLARE
    v_staged_rows          bigint;
    v_new_events           bigint;
    v_duplicate_rows       bigint;
    v_conflicting_rows     bigint;
    v_quarantined_rows     bigint;
    v_accounted_rows       bigint;

    v_batch_hash           bytea;
    v_previous_hash        bytea;
    v_previous_rows        bigint;

    v_existing_batch       boolean;
    v_affected_minutes     bigint;

BEGIN

    -- --------------------------------------------------------
    -- A. Validate the incoming batch and its source identities.
    -- --------------------------------------------------------

    IF p_query_id IS NULL THEN
        RAISE EXCEPTION 'A persistent query ID is required';
    END IF;

    IF p_batch_id IS NULL OR p_batch_id < 0 THEN
        RAISE EXCEPTION 'Invalid batch ID: %', p_batch_id;
    END IF;

    IF p_expected_rows IS NULL OR p_expected_rows < 0 THEN
        RAISE EXCEPTION
            'Invalid expected row count: %', p_expected_rows;
    END IF;

    IF p_late_after IS NULL
       OR p_late_after <= interval '0 seconds'
       OR NOT isfinite(p_late_after)
    THEN
        RAISE EXCEPTION
            'A positive, finite lateness threshold is required';
    END IF;

    SELECT count(*)
    INTO v_staged_rows
    FROM pg_temp.staging_events;

    IF v_staged_rows <> p_expected_rows THEN
        RAISE EXCEPTION
            'Incomplete batch. Expected % rows, received %',
            p_expected_rows,
            v_staged_rows;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_temp.staging_events
        WHERE source_file IS NULL
           OR btrim(source_file) = ''
           OR source_content_hash IS NULL
           OR octet_length(source_content_hash) <> 32
           OR source_line IS NULL
           OR source_line <= 0
           OR landed_at IS NULL
           OR NOT isfinite(landed_at)
           OR raw_line IS NULL
    ) THEN
        RAISE EXCEPTION
            'Missing or invalid source provenance';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_temp.staging_events
        GROUP BY source_file, source_line
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION
            'A source file position was transferred more than once';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_temp.staging_events
        GROUP BY source_file
        HAVING count(DISTINCT source_content_hash) > 1
            OR count(DISTINCT landed_at) > 1
    ) THEN
        RAISE EXCEPTION
            'Inconsistent source metadata within a file';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_temp.staging_events
        GROUP BY source_content_hash, source_line
        HAVING count(DISTINCT raw_line) > 1
    ) THEN
        RAISE EXCEPTION
            'Identical source positions contain different records';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_temp.staging_events
        WHERE structural_issue IS NOT NULL
          AND structural_issue NOT IN (
              'SHORT_RECORD',
              'EXTRA_FIELDS',
              'INVALID_QUOTING',
              'UNSUPPORTED_LAYOUT',
              'EMBEDDED_HEADER',
              'BLANK_LINE'
          )
    ) THEN
        RAISE EXCEPTION
            'Unexpected structural classification supplied by the reader';
    END IF;


    -- --------------------------------------------------------
    -- B. Establish an order-independent batch fingerprint.
    -- --------------------------------------------------------

    SELECT sha256(
        convert_to(
            COALESCE(
                string_agg(
                    encode(
                        sha256(
                            convert_to(
                                jsonb_build_array(
                                    source_file,
                                    encode(source_content_hash, 'hex'),
                                    source_line,
                                    raw_line
                                )::text,
                                'UTF8'
                            )
                        ),
                        'hex'
                    ),
                    ''
                    ORDER BY source_file, source_line
                ),
                ''
            ),
            'UTF8'
        )
    )
    INTO v_batch_hash
    FROM pg_temp.staging_events;


    -- --------------------------------------------------------
    -- C. Serialise competing batch writers.
    -- --------------------------------------------------------

    IF NOT pg_try_advisory_xact_lock(
        hashtextextended(
            current_database() || ':streaming.apply_batch',
            0
        )
    ) THEN
        RAISE EXCEPTION
            'Another streaming batch is being applied'
            USING ERRCODE = '55P03';
    END IF;


    -- --------------------------------------------------------
    -- D. Detect retries of already committed batches.
    -- --------------------------------------------------------

    SELECT
        source_rows,
        batch_hash
    INTO
        v_previous_rows,
        v_previous_hash
    FROM streaming.processed_batches
    WHERE query_id = p_query_id
      AND batch_id = p_batch_id;

    v_existing_batch := FOUND;

    IF v_existing_batch THEN

        IF v_previous_rows <> v_staged_rows
           OR v_previous_hash IS DISTINCT FROM v_batch_hash
        THEN
            RAISE EXCEPTION
                'Previously committed batch has different source data';
        END IF;

        RAISE NOTICE
            'BATCH_ALREADY_COMMITTED query_id=% batch_id=%',
            p_query_id,
            p_batch_id;

        RETURN false;

    END IF;


    -- --------------------------------------------------------
    -- E. Classify incoming records.
    -- --------------------------------------------------------

    CREATE TEMPORARY TABLE batch_classified
    ON COMMIT DROP
    AS
    WITH prepared AS (
        SELECT
            s.*,

            NULLIF(btrim(s.event_id), '') AS event_key,

            sha256(
                convert_to(s.raw_line, 'UTF8')
            ) AS payload_hash,

            CASE
                WHEN s.structural_issue IS NOT NULL
                    THEN s.structural_issue

                WHEN btrim(s.raw_line) = ''
                    THEN 'BLANK_LINE'

                WHEN NULLIF(btrim(s.event_id), '') IS NULL
                    THEN 'MISSING_EVENT_ID'

                WHEN s.event_ts IS NULL
                     OR NOT isfinite(s.event_ts)
                    THEN 'INVALID_EVENT_TIME'

                WHEN s.event_type IS NULL
                     OR s.event_type NOT IN (
                         'view',
                         'add_to_cart',
                         'purchase'
                     )
                    THEN 'UNKNOWN_EVENT_TYPE'

                WHEN NULLIF(btrim(s.category), '') IS NULL
                    THEN 'MISSING_CATEGORY'

                ELSE NULL
            END AS rejection_reason

        FROM pg_temp.staging_events AS s
    )

    SELECT
        p.*,

        row_number() OVER (
            PARTITION BY p.event_key, p.payload_hash
            ORDER BY
                p.landed_at,
                p.source_file,
                p.source_line
        ) AS payload_occurrence

    FROM prepared AS p;


    -- Confirm the classification did not drop or multiply rows.

    IF (
        SELECT count(*)
        FROM pg_temp.batch_classified
    ) <> v_staged_rows THEN
        RAISE EXCEPTION
            'Classification changed the source row count';
    END IF;


    -- --------------------------------------------------------
    -- F. Identify the event IDs affected by this batch.
    -- --------------------------------------------------------

    CREATE TEMPORARY TABLE affected_ids
    ON COMMIT DROP
    AS
    SELECT DISTINCT event_key AS event_id
    FROM pg_temp.batch_classified
    WHERE event_key IS NOT NULL
      AND structural_issue IS NULL
      AND btrim(raw_line) <> '';

    CREATE UNIQUE INDEX affected_ids_pk
        ON affected_ids (event_id);


    -- --------------------------------------------------------
    -- G. Identify conflicts across incoming and stored versions.
    -- --------------------------------------------------------

    CREATE TEMPORARY TABLE disputed_ids
    ON COMMIT DROP
    AS
    WITH versions AS (

        -- Structurally complete incoming records.

        SELECT
            c.event_key AS event_id,
            c.payload_hash

        FROM pg_temp.batch_classified AS c

        WHERE c.event_key IS NOT NULL
          AND c.structural_issue IS NULL
          AND btrim(c.raw_line) <> ''

        UNION ALL

        -- Previously stored event payloads.

        SELECT
            r.event_id,
            r.payload_hash

        FROM streaming.raw_events AS r

        JOIN pg_temp.affected_ids AS a
          ON a.event_id = r.event_id

        UNION ALL

        -- Previously quarantined business records whose
        -- event identities remain usable for comparison.

        SELECT
            q.event_id,
            sha256(convert_to(q.raw_line, 'UTF8'))

        FROM streaming.quarantine AS q

        JOIN pg_temp.affected_ids AS a
          ON a.event_id = q.event_id

        WHERE q.reason_code IN (
            'INVALID_EVENT_TIME',
            'UNKNOWN_EVENT_TYPE',
            'MISSING_CATEGORY'
        )
    )

    SELECT event_id
    FROM versions
    GROUP BY event_id
    HAVING count(DISTINCT payload_hash) > 1

    UNION

    -- A previously disputed event remains disputed.

    SELECT r.event_id
    FROM streaming.raw_events AS r

    JOIN pg_temp.affected_ids AS a
      ON a.event_id = r.event_id

    WHERE r.event_status = 'conflicting';

    CREATE UNIQUE INDEX disputed_ids_pk
        ON disputed_ids (event_id);


    -- --------------------------------------------------------
    -- H. Assign one accounting outcome to every incoming row.
    -- --------------------------------------------------------

    CREATE TEMPORARY TABLE batch_decisions
    ON COMMIT DROP
    AS
    SELECT
        c.*,

        CASE
            WHEN c.rejection_reason IS NOT NULL
                THEN 'quarantine'

            WHEN c.payload_occurrence > 1
                THEN 'duplicate'

            WHEN r.event_id IS NOT NULL
                THEN 'duplicate'

            WHEN d.event_id IS NOT NULL
                THEN 'conflicting'

            ELSE 'new'
        END AS outcome

    FROM pg_temp.batch_classified AS c

    LEFT JOIN streaming.raw_events AS r
      ON r.event_id = c.event_key
     AND r.payload_hash = c.payload_hash

    LEFT JOIN pg_temp.disputed_ids AS d
      ON d.event_id = c.event_key;


    SELECT
        count(*) FILTER (
            WHERE outcome = 'new'
        ),
        count(*) FILTER (
            WHERE outcome = 'duplicate'
        ),
        count(*) FILTER (
            WHERE outcome = 'conflicting'
        ),
        count(*) FILTER (
            WHERE outcome = 'quarantine'
        )

    INTO
        v_new_events,
        v_duplicate_rows,
        v_conflicting_rows,
        v_quarantined_rows

    FROM pg_temp.batch_decisions;


    v_accounted_rows :=
        v_new_events
        + v_duplicate_rows
        + v_conflicting_rows
        + v_quarantined_rows;

    IF v_accounted_rows <> v_staged_rows THEN
        RAISE EXCEPTION
            'Pre-write reconciliation failed. Source %, accounted %',
            v_staged_rows,
            v_accounted_rows;
    END IF;


    -- --------------------------------------------------------
    -- I. Preserve affected scoreboard keys before changes.
    -- --------------------------------------------------------

    CREATE TEMPORARY TABLE affected_minutes
    ON COMMIT DROP
    AS

    -- Existing accepted events that are becoming disputed.

    SELECT
        date_trunc('minute', r.event_ts, 'UTC') AS minute_start,
        r.category

    FROM streaming.raw_events AS r

    JOIN pg_temp.disputed_ids AS d
      ON d.event_id = r.event_id

    WHERE r.event_status = 'accepted'

    UNION

    -- New accepted activity.

    SELECT
        date_trunc('minute', b.event_ts, 'UTC'),
        btrim(b.category)

    FROM pg_temp.batch_decisions AS b

    WHERE b.outcome = 'new';


    CREATE UNIQUE INDEX affected_minutes_pk
        ON affected_minutes (minute_start, category);

    SELECT count(*)
    INTO v_affected_minutes
    FROM pg_temp.affected_minutes;


    -- --------------------------------------------------------
    -- J. Preserve malformed records.
    -- --------------------------------------------------------

    INSERT INTO streaming.quarantine (
        source_content_hash,
        source_line,
        source_file,
        raw_line,
        event_id,
        reason_code,
        reason_detail,
        landed_at
    )

    SELECT DISTINCT ON (
        source_content_hash,
        source_line
    )
        source_content_hash,
        source_line,
        source_file,
        raw_line,
        event_key,
        rejection_reason,
        reason_detail,
        landed_at

    FROM pg_temp.batch_decisions

    WHERE outcome = 'quarantine'

    ORDER BY
        source_content_hash,
        source_line,
        landed_at,
        source_file

    ON CONFLICT (
        source_content_hash,
        source_line
    )
    DO NOTHING;


    -- --------------------------------------------------------
    -- K. Withdraw previously accepted conflicting versions.
    -- --------------------------------------------------------

    UPDATE streaming.raw_events AS r

    SET event_status = 'conflicting'

    FROM pg_temp.disputed_ids AS d

    WHERE r.event_id = d.event_id
      AND r.event_status = 'accepted';


    -- --------------------------------------------------------
    -- L. Insert distinct incoming event versions.
    -- --------------------------------------------------------

    INSERT INTO streaming.raw_events (
        event_id,
        payload_hash,
        raw_line,
        event_ts,
        session_id,
        customer_id,
        product_id,
        category_raw,
        category,
        event_type_raw,
        event_type,
        quantity,
        currency_raw,
        unit_price_ghs,
        device,
        city,
        ab_variant,
        event_status,
        is_late,
        source_file,
        source_line,
        landed_at
    )

    SELECT
        event_key,
        payload_hash,
        raw_line,
        event_ts,
        session_id,
        customer_id,
        product_id,
        category_raw,
        btrim(category),
        event_type_raw,
        event_type,
        quantity,
        currency_raw,
        unit_price_ghs,
        device,
        city,
        ab_variant,

        CASE
            WHEN outcome = 'conflicting'
                THEN 'conflicting'
            ELSE 'accepted'
        END,

        landed_at - event_ts > p_late_after,

        source_file,
        source_line,
        landed_at

    FROM pg_temp.batch_decisions

    WHERE outcome IN ('new', 'conflicting');

    IF NOT FOUND AND (
        v_new_events + v_conflicting_rows
    ) > 0 THEN
        RAISE EXCEPTION
            'Expected event inserts were not applied';
    END IF;


    -- --------------------------------------------------------
    -- M. Recalculate only affected scoreboard minutes.
    -- --------------------------------------------------------

    CREATE TEMPORARY TABLE expected_scoreboard
    ON COMMIT DROP
    AS

    SELECT
        a.minute_start,
        a.category,

        count(*) FILTER (
            WHERE r.event_type = 'view'
        ) AS views,

        count(*) FILTER (
            WHERE r.event_type = 'add_to_cart'
        ) AS cart_adds,

        count(*) FILTER (
            WHERE r.event_type = 'purchase'
        ) AS purchases

    FROM pg_temp.affected_minutes AS a

    JOIN streaming.raw_events AS r
      ON r.category = a.category
     AND r.event_ts >= a.minute_start
     AND r.event_ts < a.minute_start + interval '1 minute'
     AND r.event_status = 'accepted'

    GROUP BY
        a.minute_start,
        a.category;


    -- Remove buckets that no longer contain accepted events.

    DELETE FROM streaming.scoreboard_minute AS s

    USING pg_temp.affected_minutes AS a

    WHERE s.minute_start = a.minute_start
      AND s.category = a.category

      AND NOT EXISTS (
          SELECT 1
          FROM pg_temp.expected_scoreboard AS e
          WHERE e.minute_start = s.minute_start
            AND e.category = s.category
      );


    -- Replace counts rather than incrementing previous totals.

    INSERT INTO streaming.scoreboard_minute (
        minute_start,
        category,
        views,
        cart_adds,
        purchases,
        updated_at
    )

    SELECT
        minute_start,
        category,
        views,
        cart_adds,
        purchases,
        clock_timestamp()

    FROM pg_temp.expected_scoreboard

    ON CONFLICT (minute_start, category)

    DO UPDATE SET
        views = EXCLUDED.views,
        cart_adds = EXCLUDED.cart_adds,
        purchases = EXCLUDED.purchases,
        updated_at = EXCLUDED.updated_at

    WHERE (
        streaming.scoreboard_minute.views,
        streaming.scoreboard_minute.cart_adds,
        streaming.scoreboard_minute.purchases
    )
    IS DISTINCT FROM (
        EXCLUDED.views,
        EXCLUDED.cart_adds,
        EXCLUDED.purchases
    );


    -- --------------------------------------------------------
    -- N. Validate stored event coverage.
    -- --------------------------------------------------------

    IF EXISTS (
        SELECT 1

        FROM pg_temp.batch_decisions AS b

        LEFT JOIN streaming.raw_events AS r
          ON r.event_id = b.event_key
         AND r.payload_hash = b.payload_hash

        WHERE b.outcome IN (
            'new',
            'duplicate',
            'conflicting'
        )

          AND (
              r.event_id IS NULL
              OR r.raw_line IS DISTINCT FROM b.raw_line
          )
    ) THEN
        RAISE EXCEPTION
            'An incoming event payload is missing or inconsistent';
    END IF;


    -- --------------------------------------------------------
    -- O. Validate quarantine coverage.
    -- --------------------------------------------------------

    IF EXISTS (
        SELECT 1

        FROM pg_temp.batch_decisions AS b

        LEFT JOIN streaming.quarantine AS q
          ON q.source_content_hash = b.source_content_hash
         AND q.source_line = b.source_line

        WHERE b.outcome = 'quarantine'

          AND (
              q.source_content_hash IS NULL
              OR q.raw_line IS DISTINCT FROM b.raw_line
              OR q.reason_code IS DISTINCT FROM b.rejection_reason
          )
    ) THEN
        RAISE EXCEPTION
            'A malformed source record is missing from quarantine';
    END IF;


    -- --------------------------------------------------------
    -- P. Validate accepted and conflicting event statuses.
    -- --------------------------------------------------------

    IF EXISTS (
        SELECT 1

        FROM streaming.raw_events AS r

        JOIN pg_temp.disputed_ids AS d
          ON d.event_id = r.event_id

        WHERE r.event_status = 'accepted'
    ) THEN
        RAISE EXCEPTION
            'A disputed event remains accepted';
    END IF;


    IF EXISTS (
        SELECT 1

        FROM pg_temp.batch_decisions AS b

        JOIN streaming.raw_events AS r
          ON r.event_id = b.event_key
         AND r.payload_hash = b.payload_hash

        WHERE (
            b.outcome = 'new'
            AND r.event_status <> 'accepted'
        )
        OR (
            b.outcome = 'conflicting'
            AND r.event_status <> 'conflicting'
        )
    ) THEN
        RAISE EXCEPTION
            'Stored event status differs from its classification';
    END IF;


    IF EXISTS (
        SELECT r.event_id

        FROM streaming.raw_events AS r

        JOIN pg_temp.affected_ids AS a
          ON a.event_id = r.event_id

        WHERE r.event_status = 'accepted'

        GROUP BY r.event_id

        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION
            'An event identifier has multiple accepted versions';
    END IF;


    -- --------------------------------------------------------
    -- Q. Validate transformed event and financial values.
    -- --------------------------------------------------------

    IF EXISTS (
        SELECT 1

        FROM pg_temp.batch_decisions AS b

        JOIN streaming.raw_events AS r
          ON r.event_id = b.event_key
         AND r.payload_hash = b.payload_hash

        WHERE b.outcome IN ('new', 'conflicting')

          AND (
              r.event_ts IS DISTINCT FROM b.event_ts
              OR r.category IS DISTINCT FROM btrim(b.category)
              OR r.event_type IS DISTINCT FROM b.event_type
              OR r.quantity IS DISTINCT FROM b.quantity
              OR r.unit_price_ghs IS DISTINCT FROM b.unit_price_ghs

              OR r.is_late IS DISTINCT FROM (
                  b.landed_at - b.event_ts > p_late_after
              )

              OR r.financially_usable IS DISTINCT FROM
                  COALESCE(
                      b.quantity > 0
                      AND b.unit_price_ghs > 0
                      AND b.unit_price_ghs <> 'NaN'::numeric,
                      false
                  )
          )
    ) THEN
        RAISE EXCEPTION
            'Stored values differ from transformed event values';
    END IF;


    -- --------------------------------------------------------
    -- R. Independently reconcile the affected scoreboard.
    -- --------------------------------------------------------

    IF EXISTS (
        WITH verified_counts AS (
            SELECT
                v.minute_start,
                v.category,

                count(*) FILTER (
                    WHERE v.event_type = 'view'
                ) AS views,

                count(*) FILTER (
                    WHERE v.event_type = 'add_to_cart'
                ) AS cart_adds,

                count(*) FILTER (
                    WHERE v.event_type = 'purchase'
                ) AS purchases

            FROM streaming.valid_events AS v

            JOIN pg_temp.affected_minutes AS a
              ON a.category = v.category
             AND v.event_ts >= a.minute_start
             AND v.event_ts <
                 a.minute_start + interval '1 minute'

            GROUP BY
                v.minute_start,
                v.category
        ),

        stored_counts AS (
            SELECT
                s.minute_start,
                s.category,
                s.views,
                s.cart_adds,
                s.purchases

            FROM streaming.scoreboard_minute AS s

            JOIN pg_temp.affected_minutes AS a
              ON a.minute_start = s.minute_start
             AND a.category = s.category
        )

        SELECT 1

        FROM verified_counts AS v

        FULL JOIN stored_counts AS s
          ON s.minute_start = v.minute_start
         AND s.category = v.category

        WHERE v.minute_start IS NULL
           OR s.minute_start IS NULL
           OR v.views IS DISTINCT FROM s.views
           OR v.cart_adds IS DISTINCT FROM s.cart_adds
           OR v.purchases IS DISTINCT FROM s.purchases
    ) THEN
        RAISE EXCEPTION
            'Scoreboard does not reconcile with accepted events';
    END IF;


    -- --------------------------------------------------------
    -- S. Record the successfully validated batch.
    -- --------------------------------------------------------

    INSERT INTO streaming.processed_batches (
        query_id,
        batch_id,
        source_rows,
        new_events,
        duplicate_rows,
        conflicting_rows,
        quarantined_rows,
        batch_hash
    )
    VALUES (
        p_query_id,
        p_batch_id,
        v_staged_rows,
        v_new_events,
        v_duplicate_rows,
        v_conflicting_rows,
        v_quarantined_rows,
        v_batch_hash
    );


    -- --------------------------------------------------------
    -- T. Final batch reconciliation.
    -- --------------------------------------------------------

    IF NOT EXISTS (
        SELECT 1

        FROM streaming.processed_batches

        WHERE query_id = p_query_id
          AND batch_id = p_batch_id
          AND source_rows = p_expected_rows
          AND batch_hash = v_batch_hash
          AND source_rows::numeric =
              new_events::numeric
              + duplicate_rows::numeric
              + conflicting_rows::numeric
              + quarantined_rows::numeric
    ) THEN
        RAISE EXCEPTION
            'Final batch reconciliation failed';
    END IF;


    RAISE NOTICE
        'BATCH_VALIDATED query_id=% batch_id=% source=% new=% duplicate=% conflicting=% quarantine=% affected_minutes=%',
        p_query_id,
        p_batch_id,
        v_staged_rows,
        v_new_events,
        v_duplicate_rows,
        v_conflicting_rows,
        v_quarantined_rows,
        v_affected_minutes;

    RETURN true;

END
$$;


-- Restrict execution until runtime privileges are granted deliberately.

REVOKE ALL ON FUNCTION streaming.prepare_batch()
FROM PUBLIC;

REVOKE ALL ON FUNCTION streaming.apply_batch(
    uuid,
    bigint,
    bigint,
    interval
)
FROM PUBLIC;


COMMIT;