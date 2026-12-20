-- Module 5B: restricted reporting views for SCOREBOARD RECEIPT.
--
-- Install after 03_runtime_permissions.sql.
-- These views expose reporting information without granting
-- analysts direct access to the underlying operational tables.

BEGIN;

SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';


-- 1. Event contributions and conflicting versions.
--
-- The receipt needs event-level traceability for the selected
-- category and minute. Raw source contents remain restricted.

CREATE OR REPLACE VIEW streaming.receipt_events AS
SELECT
    event_id,
    event_ts,

    date_trunc(
        'minute',
        event_ts,
        'UTC'
    ) AS minute_start,

    category,
    event_type,
    product_id,
    event_status,
    source_file,
    source_line,
    is_late,

    CASE
        WHEN event_status = 'conflicting'
        THEN encode(payload_hash, 'hex')
    END AS payload_hash

FROM streaming.raw_events

WHERE event_status IN (
    'accepted',
    'conflicting'
);


-- 2. Pipeline-wide reconciliation totals.
--
-- Batch identifiers and internal batch fingerprints are not
-- required by the reporting application.

CREATE OR REPLACE VIEW streaming.receipt_batch_totals AS
SELECT
    COUNT(*) AS committed_batches,

    COALESCE(
        SUM(source_rows),
        0
    ) AS source_occurrences,

    COALESCE(
        SUM(new_events),
        0
    ) AS new_events,

    COALESCE(
        SUM(duplicate_rows),
        0
    ) AS duplicates,

    COALESCE(
        SUM(conflicting_rows),
        0
    ) AS conflicts,

    COALESCE(
        SUM(quarantined_rows),
        0
    ) AS quarantined,

    COALESCE(
        SUM(
            source_rows
            - new_events
            - duplicate_rows
            - conflicting_rows
            - quarantined_rows
        ),
        0
    ) AS unaccounted

FROM streaming.processed_batches;


-- 3. Pipeline-wide quarantine reasons.
--
-- Only reason codes and counts are exposed. Individual rejected
-- records and their original contents remain restricted.

CREATE OR REPLACE VIEW streaming.receipt_quarantine_totals AS
SELECT
    reason_code,
    COUNT(*) AS records

FROM streaming.quarantine

GROUP BY reason_code;


-- 4. Restrict access to the reporting views.

REVOKE ALL ON
    streaming.receipt_events,
    streaming.receipt_batch_totals,
    streaming.receipt_quarantine_totals

FROM PUBLIC,
     kk5b_writer,
     kk5b_reader,
     kk5b_analyst;


GRANT SELECT ON
    streaming.receipt_events,
    streaming.receipt_batch_totals,
    streaming.receipt_quarantine_totals

TO kk5b_analyst;


-- 5. Verify the effective reader permissions before committing.

DO $$
DECLARE
    relation_name text;
BEGIN

    IF NOT pg_has_role(
        'kk5b_reader',
        'kk5b_analyst',
        'USAGE'
    ) THEN
        RAISE EXCEPTION
            'Reader does not inherit the analyst privileges';
    END IF;


    FOREACH relation_name IN ARRAY ARRAY[
        'streaming.valid_events',
        'streaming.live_scoreboard',
        'streaming.receipt_events',
        'streaming.receipt_batch_totals',
        'streaming.receipt_quarantine_totals'
    ]
    LOOP

        IF NOT has_table_privilege(
            'kk5b_reader',
            relation_name,
            'SELECT'
        ) THEN
            RAISE EXCEPTION
                'Reader cannot select from %',
                relation_name;
        END IF;


        IF has_table_privilege(
            'kk5b_reader',
            relation_name,
            'INSERT, UPDATE, DELETE, TRUNCATE'
        ) OR has_any_column_privilege(
            'kk5b_reader',
            relation_name,
            'INSERT, UPDATE'
        ) THEN
            RAISE EXCEPTION
                'Unexpected reader write permission on %',
                relation_name;
        END IF;

    END LOOP;


    FOREACH relation_name IN ARRAY ARRAY[
        'streaming.raw_events',
        'streaming.quarantine',
        'streaming.processed_batches',
        'streaming.scoreboard_minute'
    ]
    LOOP

        IF has_table_privilege(
            'kk5b_reader',
            relation_name,
            'SELECT, INSERT, UPDATE, DELETE, TRUNCATE'
        ) OR has_any_column_privilege(
            'kk5b_reader',
            relation_name,
            'SELECT, INSERT, UPDATE'
        ) THEN
            RAISE EXCEPTION
                'Unexpected direct operational access on %',
                relation_name;
        END IF;

    END LOOP;


    RAISE NOTICE 'RECEIPT_PERMISSION_CHECKS=PASS';

END
$$;


COMMIT;


SELECT 'RECEIPT_VIEWS_INSTALLED' AS status;