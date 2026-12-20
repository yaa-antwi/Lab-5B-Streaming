-- Module 5B: Kloud Kart shopper activity
-- Install the PostgreSQL storage and reporting schema.
-- Run once against a database without an existing streaming schema.

BEGIN;

SET LOCAL TIME ZONE 'UTC';
SET LOCAL lock_timeout = '10s';
SET LOCAL statement_timeout = '60s';


-- 1. Pre-installation checks

DO $$
BEGIN
    IF current_setting('server_version_num')::integer < 160000 THEN
        RAISE EXCEPTION
            'PostgreSQL 16 or later is required';
    END IF;

    IF NOT has_database_privilege(
        current_database(), 'CREATE'
    ) THEN
        RAISE EXCEPTION
            'Schema creation permission is required';
    END IF;

    IF NOT has_database_privilege(
        current_database(), 'TEMP'
    ) THEN
        RAISE EXCEPTION
            'Temporary table permission is required';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_namespace
        WHERE nspname = 'streaming'
    ) THEN
        RAISE EXCEPTION
            'The streaming schema already exists. Inspect it before applying changes.';
    END IF;

    RAISE NOTICE 'PRE_INSTALLATION_CHECKS=PASS';
END
$$;


-- 2. Application schema

CREATE SCHEMA streaming;

REVOKE ALL ON SCHEMA streaming FROM PUBLIC;


-- 3. Distinct raw event versions

CREATE TABLE streaming.raw_events (
    event_id              text NOT NULL,
    payload_hash          bytea NOT NULL,

    raw_line              text NOT NULL,

    event_ts              timestamptz,
    session_id            text,
    customer_id           text,
    product_id            bigint,

    category_raw          text,
    category              text,

    event_type_raw        text,
    event_type            text,

    quantity              bigint,
    currency_raw          text,
    unit_price_ghs        numeric(20, 4),

    device                text,
    city                  text,
    ab_variant            text,

    event_status          text NOT NULL,
    is_late               boolean,

    source_file           text NOT NULL,
    source_line           bigint NOT NULL,
    landed_at             timestamptz NOT NULL,
    ingested_at           timestamptz NOT NULL
                          DEFAULT clock_timestamp(),

    financially_usable boolean
        GENERATED ALWAYS AS (
            COALESCE(
                quantity > 0
                AND unit_price_ghs > 0
                AND unit_price_ghs <> 'NaN'::numeric,
                false
            )
        ) STORED,

    CONSTRAINT raw_events_pk
        PRIMARY KEY (event_id, payload_hash),

    CONSTRAINT raw_events_event_id_check
        CHECK (
            event_id <> ''
            AND event_id = btrim(event_id)
        ),

    CONSTRAINT raw_events_payload_check
        CHECK (
            raw_line <> ''
            AND payload_hash =
                sha256(convert_to(raw_line, 'UTF8'))
        ),

    CONSTRAINT raw_events_status_check
        CHECK (
            event_status IN ('accepted', 'conflicting')
        ),

    CONSTRAINT raw_events_activity_check
        CHECK (
            event_type IS NULL
            OR event_type IN (
                'view',
                'add_to_cart',
                'purchase'
            )
        ),

    CONSTRAINT raw_events_accepted_fields_check
        CHECK (
            event_status <> 'accepted'
            OR (
                event_ts IS NOT NULL
                AND isfinite(event_ts)
                AND event_type IS NOT NULL
                AND category IS NOT NULL
                AND btrim(category) <> ''
                AND is_late IS NOT NULL
            )
        ),

    CONSTRAINT raw_events_source_file_check
        CHECK (btrim(source_file) <> ''),

    CONSTRAINT raw_events_source_line_check
        CHECK (source_line > 0),

    CONSTRAINT raw_events_landed_at_check
        CHECK (isfinite(landed_at))
);


-- Allow multiple disputed versions of an identifier,
-- but at most one accepted version.

CREATE UNIQUE INDEX raw_events_one_accepted_id_idx
    ON streaming.raw_events (event_id)
    WHERE event_status = 'accepted';


-- Support recalculation of affected category-minute totals.

CREATE INDEX raw_events_category_time_idx
    ON streaming.raw_events (category, event_ts)
    WHERE event_status = 'accepted';


-- 4. Malformed and unclassifiable records

CREATE TABLE streaming.quarantine (
    source_content_hash   bytea NOT NULL,
    source_line           bigint NOT NULL,

    source_file           text NOT NULL,
    raw_line              text NOT NULL,

    event_id              text,
    reason_code           text NOT NULL,
    reason_detail         text,

    landed_at             timestamptz NOT NULL,
    quarantined_at        timestamptz NOT NULL
                          DEFAULT clock_timestamp(),

    CONSTRAINT quarantine_pk
        PRIMARY KEY (source_content_hash, source_line),

    CONSTRAINT quarantine_source_hash_check
        CHECK (octet_length(source_content_hash) = 32),

    CONSTRAINT quarantine_source_file_check
        CHECK (btrim(source_file) <> ''),

    CONSTRAINT quarantine_source_line_check
        CHECK (source_line > 0),

    CONSTRAINT quarantine_reason_check
        CHECK (
            reason_code IN (
                'SHORT_RECORD',
                'EXTRA_FIELDS',
                'INVALID_QUOTING',
                'UNSUPPORTED_LAYOUT',
                'EMBEDDED_HEADER',
                'BLANK_LINE',
                'MISSING_EVENT_ID',
                'INVALID_EVENT_TIME',
                'UNKNOWN_EVENT_TYPE',
                'MISSING_CATEGORY'
            )
        ),

    CONSTRAINT quarantine_landed_at_check
        CHECK (isfinite(landed_at))
);


-- 5. Minute-level category scoreboard

CREATE TABLE streaming.scoreboard_minute (
    minute_start          timestamptz NOT NULL,
    category              text NOT NULL,

    views                 bigint NOT NULL DEFAULT 0,
    cart_adds             bigint NOT NULL DEFAULT 0,
    purchases             bigint NOT NULL DEFAULT 0,

    updated_at            timestamptz NOT NULL
                          DEFAULT clock_timestamp(),

    CONSTRAINT scoreboard_minute_pk
        PRIMARY KEY (minute_start, category),

    CONSTRAINT scoreboard_minute_boundary_check
        CHECK (
            isfinite(minute_start)
            AND minute_start =
                date_trunc('minute', minute_start, 'UTC')
        ),

    CONSTRAINT scoreboard_category_check
        CHECK (
            category <> ''
            AND category = btrim(category)
        ),

    CONSTRAINT scoreboard_counts_check
        CHECK (
            views >= 0
            AND cart_adds >= 0
            AND purchases >= 0
        ),

    CONSTRAINT scoreboard_nonempty_check
        CHECK (
            views > 0
            OR cart_adds > 0
            OR purchases > 0
        )
);


-- 6. Successfully applied streaming batches

CREATE TABLE streaming.processed_batches (
    query_id              uuid NOT NULL,
    batch_id              bigint NOT NULL,

    source_rows           bigint NOT NULL,

    new_events            bigint NOT NULL,
    duplicate_rows        bigint NOT NULL,
    conflicting_rows      bigint NOT NULL,
    quarantined_rows      bigint NOT NULL,

    committed_at          timestamptz NOT NULL
                          DEFAULT clock_timestamp(),

    CONSTRAINT processed_batches_pk
        PRIMARY KEY (query_id, batch_id),

    CONSTRAINT processed_batches_id_check
        CHECK (batch_id >= 0),

    CONSTRAINT processed_batches_counts_check
        CHECK (
            source_rows >= 0
            AND new_events >= 0
            AND duplicate_rows >= 0
            AND conflicting_rows >= 0
            AND quarantined_rows >= 0
        ),

    CONSTRAINT processed_batches_reconciliation_check
        CHECK (
            source_rows::numeric =
                new_events::numeric
                + duplicate_rows::numeric
                + conflicting_rows::numeric
                + quarantined_rows::numeric
        )
);


-- 7. Accepted shopper activity for analysts

CREATE VIEW streaming.valid_events AS
SELECT
    event_id,
    event_ts,
    (event_ts AT TIME ZONE 'UTC')::date AS event_date,

    date_trunc(
        'minute',
        event_ts,
        'UTC'
    ) AS minute_start,

    session_id,
    customer_id,
    product_id,
    category,
    event_type,
    quantity,
    unit_price_ghs,
    financially_usable,

    CASE
        WHEN event_type = 'purchase'
             AND financially_usable
        THEN quantity * unit_price_ghs
    END AS purchase_amount_ghs,

    device,
    city,
    ab_variant,
    is_late,
    landed_at,
    ingested_at

FROM streaming.raw_events

WHERE event_status = 'accepted';


-- 8. Stable reporting interface

CREATE VIEW streaming.live_scoreboard AS
SELECT
    minute_start,
    category,
    views,
    cart_adds,
    purchases,
    updated_at

FROM streaming.scoreboard_minute;


-- 9. Restrict default access

REVOKE ALL ON ALL TABLES IN SCHEMA streaming
FROM PUBLIC;


-- 10. Validate installed objects

DO $$
DECLARE
    expected_table text;
    expected_view text;
BEGIN
    FOREACH expected_table IN ARRAY ARRAY[
        'raw_events',
        'quarantine',
        'scoreboard_minute',
        'processed_batches'
    ]
    LOOP
        IF NOT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = 'streaming'
              AND table_name = expected_table
              AND table_type = 'BASE TABLE'
        ) THEN
            RAISE EXCEPTION
                'Missing table: %', expected_table;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM information_schema.table_constraints
            WHERE table_schema = 'streaming'
              AND table_name = expected_table
              AND constraint_type = 'PRIMARY KEY'
        ) THEN
            RAISE EXCEPTION
                'Missing primary key: %', expected_table;
        END IF;
    END LOOP;

    FOREACH expected_view IN ARRAY ARRAY[
        'valid_events',
        'live_scoreboard'
    ]
    LOOP
        IF NOT EXISTS (
            SELECT 1
            FROM information_schema.views
            WHERE table_schema = 'streaming'
              AND table_name = expected_view
        ) THEN
            RAISE EXCEPTION
                'Missing view: %', expected_view;
        END IF;
    END LOOP;

    RAISE NOTICE 'DATABASE_OBJECT_CHECKS=PASS';
END
$$;


-- 11. Test constraints using temporary transactional changes

SAVEPOINT schema_validation;


DO $$
DECLARE
    test_id       text := gen_random_uuid()::text;
    test_payload  text := 'synthetic validation event';
    test_version  text := 'synthetic conflicting event';
    test_time     timestamptz := clock_timestamp();
    test_query    uuid := gen_random_uuid();
    failed_rule   text;
BEGIN

    -- A valid event must be accepted.

    INSERT INTO streaming.raw_events (
        event_id,
        payload_hash,
        raw_line,
        event_ts,
        category,
        event_type,
        quantity,
        unit_price_ghs,
        event_status,
        is_late,
        source_file,
        source_line,
        landed_at
    )
    VALUES (
        test_id,
        sha256(convert_to(test_payload, 'UTF8')),
        test_payload,
        test_time,
        'validation',
        'purchase',
        2,
        10.00,
        'accepted',
        false,
        'schema_validation.csv',
        1,
        test_time
    );

    IF NOT EXISTS (
        SELECT 1
        FROM streaming.valid_events
        WHERE event_id = test_id
          AND financially_usable
          AND purchase_amount_ghs = 20.00
    ) THEN
        RAISE EXCEPTION
            'Accepted event or purchase calculation failed';
    END IF;


    -- An identical payload must not be stored twice.

    BEGIN
        INSERT INTO streaming.raw_events (
            event_id,
            payload_hash,
            raw_line,
            event_ts,
            category,
            event_type,
            event_status,
            is_late,
            source_file,
            source_line,
            landed_at
        )
        VALUES (
            test_id,
            sha256(convert_to(test_payload, 'UTF8')),
            test_payload,
            test_time,
            'validation',
            'purchase',
            'accepted',
            false,
            'replayed_validation.csv',
            1,
            test_time
        );

        RAISE EXCEPTION
            'Duplicate event version was accepted';

    EXCEPTION
        WHEN unique_violation THEN
            NULL;
    END;


    -- A second accepted version of the same ID must fail.

    BEGIN
        INSERT INTO streaming.raw_events (
            event_id,
            payload_hash,
            raw_line,
            event_ts,
            category,
            event_type,
            event_status,
            is_late,
            source_file,
            source_line,
            landed_at
        )
        VALUES (
            test_id,
            sha256(convert_to(test_version, 'UTF8')),
            test_version,
            test_time,
            'validation',
            'view',
            'accepted',
            false,
            'conflicting_validation.csv',
            1,
            test_time
        );

        RAISE EXCEPTION
            'Multiple accepted event versions were allowed';

    EXCEPTION
        WHEN unique_violation THEN
            GET STACKED DIAGNOSTICS
                failed_rule = CONSTRAINT_NAME;

            IF failed_rule <> 'raw_events_one_accepted_id_idx' THEN
                RAISE;
            END IF;
    END;


    -- An invalid payload fingerprint must fail.

    BEGIN
        INSERT INTO streaming.raw_events (
            event_id,
            payload_hash,
            raw_line,
            event_status,
            source_file,
            source_line,
            landed_at
        )
        VALUES (
            gen_random_uuid()::text,
            sha256(convert_to(test_payload, 'UTF8')),
            test_version,
            'conflicting',
            'schema_validation.csv',
            2,
            test_time
        );

        RAISE EXCEPTION
            'An incorrect payload fingerprint was accepted';

    EXCEPTION
        WHEN check_violation THEN
            GET STACKED DIAGNOSTICS
                failed_rule = CONSTRAINT_NAME;

            IF failed_rule <> 'raw_events_payload_check' THEN
                RAISE;
            END IF;
    END;


    -- Conflicting versions must remain available for investigation.

    UPDATE streaming.raw_events
    SET event_status = 'conflicting'
    WHERE event_id = test_id;

    INSERT INTO streaming.raw_events (
        event_id,
        payload_hash,
        raw_line,
        event_ts,
        category,
        event_type,
        event_status,
        source_file,
        source_line,
        landed_at
    )
    VALUES (
        test_id,
        sha256(convert_to(test_version, 'UTF8')),
        test_version,
        test_time,
        'validation',
        'view',
        'conflicting',
        'conflicting_validation.csv',
        1,
        test_time
    );

    IF (
        SELECT count(*)
        FROM streaming.raw_events
        WHERE event_id = test_id
    ) <> 2 THEN
        RAISE EXCEPTION
            'Conflicting versions were not preserved';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM streaming.valid_events
        WHERE event_id = test_id
    ) THEN
        RAISE EXCEPTION
            'A disputed event is visible in valid_events';
    END IF;


    -- A malformed record must be stored with its reason.

    INSERT INTO streaming.quarantine (
        source_content_hash,
        source_line,
        source_file,
        raw_line,
        reason_code,
        landed_at
    )
    VALUES (
        sha256(convert_to(test_payload, 'UTF8')),
        1,
        'schema_validation.csv',
        'incomplete,record',
        'SHORT_RECORD',
        test_time
    );


    -- Renaming a replayed file must not duplicate
    -- the same malformed occurrence.

    BEGIN
        INSERT INTO streaming.quarantine (
            source_content_hash,
            source_line,
            source_file,
            raw_line,
            reason_code,
            landed_at
        )
        VALUES (
            sha256(convert_to(test_payload, 'UTF8')),
            1,
            'renamed_validation.csv',
            'incomplete,record',
            'SHORT_RECORD',
            test_time
        );

        RAISE EXCEPTION
            'Duplicate quarantine occurrence was accepted';

    EXCEPTION
        WHEN unique_violation THEN
            NULL;
    END;


    -- A valid scoreboard row must be visible.

    INSERT INTO streaming.scoreboard_minute (
        minute_start,
        category,
        views,
        cart_adds,
        purchases
    )
    VALUES (
        date_trunc('minute', test_time, 'UTC'),
        'validation',
        3,
        2,
        1
    );

    IF NOT EXISTS (
        SELECT 1
        FROM streaming.live_scoreboard
        WHERE category = 'validation'
          AND views = 3
          AND cart_adds = 2
          AND purchases = 1
    ) THEN
        RAISE EXCEPTION
            'Scoreboard view validation failed';
    END IF;


    -- Negative scoreboard counts must fail.

    BEGIN
        INSERT INTO streaming.scoreboard_minute (
            minute_start,
            category,
            views,
            cart_adds,
            purchases
        )
        VALUES (
            date_trunc('minute', test_time, 'UTC'),
            'negative_validation',
            -1,
            1,
            0
        );

        RAISE EXCEPTION
            'Negative scoreboard counts were accepted';

    EXCEPTION
        WHEN check_violation THEN
            GET STACKED DIAGNOSTICS
                failed_rule = CONSTRAINT_NAME;

            IF failed_rule <> 'scoreboard_counts_check' THEN
                RAISE;
            END IF;
    END;


    -- Duplicate category-minute rows must fail.

    BEGIN
        INSERT INTO streaming.scoreboard_minute (
            minute_start,
            category,
            views
        )
        VALUES (
            date_trunc('minute', test_time, 'UTC'),
            'validation',
            1
        );

        RAISE EXCEPTION
            'Duplicate scoreboard minute was accepted';

    EXCEPTION
        WHEN unique_violation THEN
            NULL;
    END;


    -- A correctly reconciled batch must be accepted.

    INSERT INTO streaming.processed_batches (
        query_id,
        batch_id,
        source_rows,
        new_events,
        duplicate_rows,
        conflicting_rows,
        quarantined_rows
    )
    VALUES (
        test_query,
        0,
        10,
        6,
        2,
        1,
        1
    );


    -- The same committed batch must not be recorded twice.

    BEGIN
        INSERT INTO streaming.processed_batches (
            query_id,
            batch_id,
            source_rows,
            new_events,
            duplicate_rows,
            conflicting_rows,
            quarantined_rows
        )
        VALUES (
            test_query,
            0,
            10,
            6,
            2,
            1,
            1
        );

        RAISE EXCEPTION
            'Duplicate batch was accepted';

    EXCEPTION
        WHEN unique_violation THEN
            NULL;
    END;


    -- A batch with missing source records must fail.

    BEGIN
        INSERT INTO streaming.processed_batches (
            query_id,
            batch_id,
            source_rows,
            new_events,
            duplicate_rows,
            conflicting_rows,
            quarantined_rows
        )
        VALUES (
            test_query,
            1,
            10,
            5,
            2,
            1,
            1
        );

        RAISE EXCEPTION
            'An unreconciled batch was accepted';

    EXCEPTION
        WHEN check_violation THEN
            GET STACKED DIAGNOSTICS
                failed_rule = CONSTRAINT_NAME;

            IF failed_rule <>
                'processed_batches_reconciliation_check'
            THEN
                RAISE;
            END IF;
    END;


    RAISE NOTICE 'CONSTRAINT_CHECKS=PASS';
END
$$;


-- Remove all test records while retaining the database schema.

ROLLBACK TO SAVEPOINT schema_validation;

RELEASE SAVEPOINT schema_validation;


-- 12. Confirm the installed schema contains no test records.

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM streaming.raw_events
    ) OR EXISTS (
        SELECT 1 FROM streaming.quarantine
    ) OR EXISTS (
        SELECT 1 FROM streaming.scoreboard_minute
    ) OR EXISTS (
        SELECT 1 FROM streaming.processed_batches
    ) THEN
        RAISE EXCEPTION
            'Validation records remain in the application tables';
    END IF;

    RAISE NOTICE 'POST_INSTALLATION_CHECKS=PASS';
END
$$;


COMMIT;


SELECT
    'SCHEMA_INSTALLATION_SUCCESS' AS status;