-- Module 5B: isolated scoreboard migration rehearsal.
--
-- Run only against the newly prepared incident database.
-- Existing operational tables and reporting views remain unchanged.

\set ON_ERROR_STOP on

BEGIN;

SET LOCAL TIME ZONE 'UTC';
SET LOCAL lock_timeout = '10s';
SET LOCAL statement_timeout = '60s';

-- The caller must supply the intended rehearsal database.

SELECT set_config(
    'kk5b.expected_database',
    :'expected_database',
    true
);

DO $$
BEGIN
    IF current_database() !~ '^kk5b_load_[0-9a-f]{32}$' THEN
        RAISE EXCEPTION
            'Migration rehearsal requires an isolated database';
    END IF;

    IF current_database() IS DISTINCT FROM
        current_setting('kk5b.expected_database')
    THEN
        RAISE EXCEPTION
            'Unexpected migration database';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_namespace
        WHERE nspname = 'migration_drill'
    ) THEN
        RAISE EXCEPTION
            'Migration rehearsal already exists';
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM streaming.valid_events
    ) THEN
        RAISE EXCEPTION
            'Accepted event history is required';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM streaming.processed_batches
        WHERE source_rows <>
            new_events
            + duplicate_rows
            + conflicting_rows
            + quarantined_rows
    ) THEN
        RAISE EXCEPTION
            'Existing batch reconciliation failed';
    END IF;

    RAISE NOTICE 'MIGRATION_DATABASE_CHECK=PASS';
END
$$;

CREATE SCHEMA migration_drill;

REVOKE ALL ON SCHEMA migration_drill
FROM PUBLIC;

-- Version 1 groups activity by minute and category.

CREATE TABLE migration_drill.scoreboard_v1 (
    minute_start timestamptz NOT NULL,
    category text NOT NULL,
    views bigint NOT NULL CHECK (views >= 0),
    cart_adds bigint NOT NULL CHECK (cart_adds >= 0),
    purchases bigint NOT NULL CHECK (purchases >= 0),

    PRIMARY KEY (
        minute_start,
        category
    ),

    CHECK (btrim(category) <> '')
);

-- Version 2 introduces the device grouping.

CREATE TABLE migration_drill.scoreboard_v2 (
    minute_start timestamptz NOT NULL,
    category text NOT NULL,
    device text NOT NULL,
    views bigint NOT NULL CHECK (views >= 0),
    cart_adds bigint NOT NULL CHECK (cart_adds >= 0),
    purchases bigint NOT NULL CHECK (purchases >= 0),

    PRIMARY KEY (
        minute_start,
        category,
        device
    ),

    CHECK (btrim(category) <> ''),
    CHECK (btrim(device) <> '')
);

-- One row controls the published rehearsal version.

CREATE TABLE migration_drill.reporting_version (
    singleton boolean PRIMARY KEY
        DEFAULT true
        CHECK (singleton),

    version_number smallint NOT NULL
        CHECK (version_number IN (1, 2)),

    switched_at timestamptz NOT NULL
        DEFAULT clock_timestamp()
);

INSERT INTO migration_drill.reporting_version (
    singleton,
    version_number
)
VALUES (
    true,
    1
);

-- Both versions expose the same reporting columns.
-- A null device represents the original combined-device grouping.

CREATE VIEW migration_drill.published_scoreboard AS

SELECT
    s.minute_start,
    s.category,
    NULL::text AS device,
    s.views,
    s.cart_adds,
    s.purchases
FROM migration_drill.scoreboard_v1 AS s
JOIN migration_drill.reporting_version AS v
    ON v.version_number = 1

UNION ALL

SELECT
    s.minute_start,
    s.category,
    s.device,
    s.views,
    s.cart_adds,
    s.purchases
FROM migration_drill.scoreboard_v2 AS s
JOIN migration_drill.reporting_version AS v
    ON v.version_number = 2;

-- Independently calculate the expected original scoreboard.

CREATE VIEW migration_drill.expected_v1 AS

SELECT
    minute_start,
    category,

    count(*) FILTER (
        WHERE event_type = 'view'
    ) AS views,

    count(*) FILTER (
        WHERE event_type = 'add_to_cart'
    ) AS cart_adds,

    count(*) FILTER (
        WHERE event_type = 'purchase'
    ) AS purchases

FROM streaming.valid_events

GROUP BY
    minute_start,
    category;

-- Independently calculate the expected revised scoreboard.

CREATE VIEW migration_drill.expected_v2 AS

SELECT
    minute_start,
    category,

    coalesce(
        nullif(lower(btrim(device)), ''),
        'unknown'
    ) AS device,

    count(*) FILTER (
        WHERE event_type = 'view'
    ) AS views,

    count(*) FILTER (
        WHERE event_type = 'add_to_cart'
    ) AS cart_adds,

    count(*) FILTER (
        WHERE event_type = 'purchase'
    ) AS purchases

FROM streaming.valid_events

GROUP BY 1, 2, 3;

REVOKE ALL ON ALL TABLES
IN SCHEMA migration_drill
FROM PUBLIC;

GRANT USAGE ON SCHEMA migration_drill
TO kk5b_writer, kk5b_analyst;

GRANT SELECT, INSERT, DELETE
ON migration_drill.scoreboard_v1,
   migration_drill.scoreboard_v2
TO kk5b_writer;

GRANT SELECT
ON migration_drill.expected_v1,
   migration_drill.expected_v2,
   migration_drill.reporting_version,
   migration_drill.published_scoreboard
TO kk5b_writer;

GRANT UPDATE (
    version_number,
    switched_at
)
ON migration_drill.reporting_version
TO kk5b_writer;

GRANT SELECT
ON migration_drill.published_scoreboard
TO kk5b_analyst;

DO $$
BEGIN
    IF (
        SELECT count(*)
        FROM migration_drill.reporting_version
    ) <> 1 THEN
        RAISE EXCEPTION
            'Unexpected reporting version configuration';
    END IF;

    IF (
        SELECT version_number
        FROM migration_drill.reporting_version
    ) <> 1 THEN
        RAISE EXCEPTION
            'Original reporting version was not selected';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM migration_drill.scoreboard_v1
    ) OR EXISTS (
        SELECT 1
        FROM migration_drill.scoreboard_v2
    ) THEN
        RAISE EXCEPTION
            'Migration tables must start empty';
    END IF;

    IF NOT has_table_privilege(
        'kk5b_reader',
        'migration_drill.published_scoreboard',
        'SELECT'
    ) THEN
        RAISE EXCEPTION
            'Reader cannot access the reporting interface';
    END IF;

    IF has_table_privilege(
        'kk5b_reader',
        'migration_drill.reporting_version',
        'UPDATE'
    ) THEN
        RAISE EXCEPTION
            'Reader can change the reporting version';
    END IF;

    RAISE NOTICE 'MIGRATION_INSTALLATION_CHECKS=PASS';
END
$$;

COMMIT;

SELECT 'MIGRATION_SCHEMA_INSTALLED' AS status;