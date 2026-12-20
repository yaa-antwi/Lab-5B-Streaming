-- Runtime permissions for the Kloud Kart streaming pipeline.
--
-- Run as the database administrator after installing the schema
-- and batch processing functions.
--
-- Passwords are assigned separately through psql.

BEGIN;

SET LOCAL lock_timeout = '10s';

-- Create the application roles without resetting existing passwords.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'kk5b_writer'
    ) THEN
        CREATE ROLE kk5b_writer
            LOGIN
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOREPLICATION
            NOBYPASSRLS;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'kk5b_analyst'
    ) THEN
        CREATE ROLE kk5b_analyst
            NOLOGIN
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOREPLICATION
            NOBYPASSRLS;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'kk5b_reader'
    ) THEN
        CREATE ROLE kk5b_reader
            LOGIN
            INHERIT
            NOSUPERUSER
            NOCREATEDB
            NOCREATEROLE
            NOREPLICATION
            NOBYPASSRLS;
    END IF;
END
$$;

-- Reject unexpected administrative privileges or role memberships.

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname IN (
            'kk5b_writer',
            'kk5b_analyst',
            'kk5b_reader'
        )
        AND (
            rolsuper
            OR rolcreatedb
            OR rolcreaterole
            OR rolreplication
            OR rolbypassrls
        )
    ) THEN
        RAISE EXCEPTION
            'A runtime role has administrative privileges';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE (
            rolname IN ('kk5b_writer', 'kk5b_reader')
            AND NOT rolcanlogin
        )
        OR (
            rolname = 'kk5b_analyst'
            AND rolcanlogin
        )
    ) THEN
        RAISE EXCEPTION
            'Unexpected runtime login configuration';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM pg_auth_members AS membership
        JOIN pg_roles AS member_role
          ON member_role.oid = membership.member
        JOIN pg_roles AS granted_role
          ON granted_role.oid = membership.roleid
        WHERE member_role.rolname IN (
            'kk5b_writer',
            'kk5b_reader',
            'kk5b_analyst'
        )
        AND NOT (
            member_role.rolname = 'kk5b_reader'
            AND granted_role.rolname = 'kk5b_analyst'
            AND NOT membership.admin_option
        )
    ) THEN
        RAISE EXCEPTION
            'Unexpected runtime role membership';
    END IF;
END
$$;

-- The reader inherits the analyst permissions.

GRANT kk5b_analyst TO kk5b_reader
    WITH INHERIT TRUE;

-- Grant access to the current database.

DO $$
BEGIN
    EXECUTE format(
        'GRANT CONNECT, TEMPORARY ON DATABASE %I TO kk5b_writer',
        current_database()
    );

    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO kk5b_analyst',
        current_database()
    );
END
$$;

-- Remove existing direct permissions within the streaming schema.

REVOKE ALL ON SCHEMA streaming
FROM PUBLIC, kk5b_writer, kk5b_analyst, kk5b_reader;

REVOKE ALL ON ALL TABLES IN SCHEMA streaming
FROM PUBLIC, kk5b_writer, kk5b_analyst, kk5b_reader;

REVOKE ALL ON ALL FUNCTIONS IN SCHEMA streaming
FROM PUBLIC, kk5b_writer, kk5b_analyst, kk5b_reader;

-- Allow the runtime roles to access approved schema objects.

GRANT USAGE ON SCHEMA streaming
TO kk5b_writer, kk5b_analyst;

-- The writer stages and applies incoming batches.

GRANT EXECUTE ON FUNCTION streaming.prepare_batch()
TO kk5b_writer;

GRANT EXECUTE ON FUNCTION streaming.apply_batch(
    uuid,
    bigint,
    bigint,
    interval
)
TO kk5b_writer;

-- Preserve event history, rejected records and batch reconciliation.

GRANT SELECT, INSERT ON
    streaming.raw_events,
    streaming.quarantine,
    streaming.processed_batches
TO kk5b_writer;

-- A conflicting event can change the status of an existing event.

GRANT UPDATE (event_status)
ON streaming.raw_events
TO kk5b_writer;

-- Recalculate affected scoreboard minutes after corrections.

GRANT SELECT, INSERT, DELETE
ON streaming.scoreboard_minute
TO kk5b_writer;

GRANT UPDATE (
    views,
    cart_adds,
    purchases,
    updated_at
)
ON streaming.scoreboard_minute
TO kk5b_writer;

-- Approved reporting views.

GRANT SELECT ON
    streaming.valid_events,
    streaming.live_scoreboard
TO kk5b_writer, kk5b_analyst;

-- Verify effective access after applying the grants.

DO $$
DECLARE
    relation_name text;
    function_name text;
BEGIN
    IF NOT has_database_privilege(
        'kk5b_writer',
        current_database(),
        'TEMPORARY'
    ) THEN
        RAISE EXCEPTION
            'Writer cannot create temporary staging tables';
    END IF;

    IF NOT has_schema_privilege(
        'kk5b_writer',
        'streaming',
        'USAGE'
    ) OR NOT has_schema_privilege(
        'kk5b_reader',
        'streaming',
        'USAGE'
    ) THEN
        RAISE EXCEPTION
            'Runtime schema access is missing';
    END IF;

    IF has_schema_privilege(
        'kk5b_writer',
        'streaming',
        'CREATE'
    ) OR has_schema_privilege(
        'kk5b_reader',
        'streaming',
        'CREATE'
    ) THEN
        RAISE EXCEPTION
            'Runtime accounts must not create streaming objects';
    END IF;

    FOREACH function_name IN ARRAY ARRAY[
        'streaming.prepare_batch()',
        'streaming.apply_batch(uuid,bigint,bigint,interval)'
    ]
    LOOP
        IF NOT has_function_privilege(
            'kk5b_writer',
            function_name,
            'EXECUTE'
        ) THEN
            RAISE EXCEPTION
                'Writer cannot execute %', function_name;
        END IF;

        IF has_function_privilege(
            'kk5b_reader',
            function_name,
            'EXECUTE'
        ) THEN
            RAISE EXCEPTION
                'Reader can execute %', function_name;
        END IF;
    END LOOP;

    FOREACH relation_name IN ARRAY ARRAY[
        'streaming.raw_events',
        'streaming.quarantine',
        'streaming.processed_batches',
        'streaming.scoreboard_minute'
    ]
    LOOP
        IF NOT has_table_privilege(
            'kk5b_writer',
            relation_name,
            'SELECT'
        ) OR NOT has_table_privilege(
            'kk5b_writer',
            relation_name,
            'INSERT'
        ) THEN
            RAISE EXCEPTION
                'Writer access is incomplete for %',
                relation_name;
        END IF;

        IF has_table_privilege(
            'kk5b_reader',
            relation_name,
            'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER'
        ) OR has_any_column_privilege(
            'kk5b_reader',
            relation_name,
            'SELECT, INSERT, UPDATE, REFERENCES'
        ) THEN
            RAISE EXCEPTION
                'Reader has direct access to %',
                relation_name;
        END IF;

        IF has_table_privilege(
            'kk5b_writer',
            relation_name,
            'TRUNCATE'
        ) THEN
            RAISE EXCEPTION
                'Writer can truncate %', relation_name;
        END IF;

        IF relation_name <> 'streaming.scoreboard_minute'
           AND has_table_privilege(
               'kk5b_writer',
               relation_name,
               'DELETE'
           ) THEN
            RAISE EXCEPTION
                'Writer can delete from %', relation_name;
        END IF;
    END LOOP;

    IF NOT has_column_privilege(
        'kk5b_writer',
        'streaming.raw_events',
        'event_status',
        'UPDATE'
    ) THEN
        RAISE EXCEPTION
            'Writer cannot update conflicting event status';
    END IF;

    IF NOT has_table_privilege(
        'kk5b_writer',
        'streaming.scoreboard_minute',
        'DELETE'
    ) THEN
        RAISE EXCEPTION
            'Writer cannot correct scoreboard minutes';
    END IF;

    FOREACH relation_name IN ARRAY ARRAY[
        'streaming.valid_events',
        'streaming.live_scoreboard'
    ]
    LOOP
        IF NOT has_table_privilege(
            'kk5b_reader',
            relation_name,
            'SELECT'
        ) THEN
            RAISE EXCEPTION
                'Reader cannot query %', relation_name;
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
                'Reader has write access to %',
                relation_name;
        END IF;
    END LOOP;

    RAISE NOTICE 'RUNTIME_PERMISSION_CHECKS=PASS';
END
$$;

COMMIT;

SELECT 'RUNTIME_PERMISSIONS_INSTALLED' AS status;