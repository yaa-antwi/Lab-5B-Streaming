#!/usr/bin/env python3
"""Prepare an isolated Kloud Kart incident rehearsal environment."""

import argparse
import hashlib
import json
import tempfile

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from run_load_test import (
    ROOT,
    TEST_PREFIX,
    admin_database,
    baseline,
    database_command,
    install_database,
    protected_file_state,
    start_container,
    validate_database_name,
    validate_environment,
)


def utc_now():
    """Return the current UTC timestamp."""

    return datetime.now(timezone.utc).isoformat()


def file_hash(path):
    """Calculate a file fingerprint without loading it into memory."""

    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for block in iter(
            lambda: stream.read(1024 * 1024),
            b"",
        ):
            digest.update(block)

    return digest.hexdigest()


def protected_hashes():
    """Fingerprint the original landing and checkpoint files."""

    result = {}

    directories = (
        ROOT / "landing",
        ROOT / "checkpoints" / "shopper_events",
    )

    for directory in directories:

        if not directory.is_dir():
            raise FileNotFoundError(directory)

        for path in sorted(directory.rglob("*")):

            if path.is_file():
                key = str(path.relative_to(ROOT))
                result[key] = file_hash(path)

    return result


def capture_protected_state(database):
    """Capture database counts and protected filesystem state."""

    return {
        "database": baseline(database),
        "files": protected_file_state(),
        "hashes": protected_hashes(),
    }


def write_manifest(path, manifest):
    """Persist the rehearsal configuration atomically."""

    temporary = path.with_suffix(".tmp")

    temporary.write_text(
        json.dumps(
            manifest,
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    temporary.replace(path)


def verify_empty_database(database):
    """Confirm that the rehearsal starts without existing records."""

    state = baseline(database)

    if any(
        value not in (0, None)
        for value in state.values()
    ):
        raise RuntimeError(
            "The incident database is not empty"
        )

    print("DRILL_DATABASE_EMPTY=PASS")


def verify_empty_directories(*directories):
    """Confirm that the rehearsal paths contain no existing files."""

    for directory in directories:

        if not directory.is_dir():
            raise FileNotFoundError(directory)

        if any(directory.iterdir()):
            raise RuntimeError(
                f"Directory is not empty: {directory}"
            )

    print("DRILL_DIRECTORIES_EMPTY=PASS")


def prepare():
    """Prepare a persistent, isolated incident rehearsal."""

    original_mounts = validate_environment()
    original_database = admin_database()

    if original_database != "kloudkart":
        raise RuntimeError(
            "Unexpected original database"
        )

    protected_before = capture_protected_state(
        original_database
    )

    run_id = uuid4().hex

    # Reuse the database naming contract already enforced
    # by the existing load test safety functions.

    database = TEST_PREFIX + run_id
    container = "kk5b-drill-" + run_id

    validate_database_name(
        database,
        original_database,
    )

    directory = Path(
        tempfile.mkdtemp(prefix="kk5b_drill_")
    ).resolve()

    landing = directory / "landing"
    checkpoints = directory / "checkpoints"
    staging = directory / "staging"

    for path in (
        landing,
        checkpoints,
        staging,
    ):
        path.mkdir()

    verify_empty_directories(
        landing,
        checkpoints,
        staging,
    )

    manifest_path = directory / "incident_manifest.json"

    manifest = {
        "run_id": run_id,
        "created_at": utc_now(),
        "status": "PREPARING",
        "original_database": original_database,
        "database": database,
        "container": container,
        "directory": str(directory),
        "landing": str(landing),
        "checkpoints": str(checkpoints),
        "staging": str(staging),
        "database_created": False,
        "container_verified": False,
        "protected_before": protected_before,
    }

    write_manifest(
        manifest_path,
        manifest,
    )

    print(f"RUN_ID={run_id}")
    print(f"DRILL_DATABASE={database}")
    print(f"DRILL_CONTAINER={container}")
    print(f"DRILL_DIRECTORY={directory}")
    print(f"DRILL_MANIFEST={manifest_path}")

    try:

        database_command(
            original_database,
            f"CREATE DATABASE {database};",
        )

        manifest["database_created"] = True

        write_manifest(
            manifest_path,
            manifest,
        )

        install_database(database)

        print("DRILL_SCHEMA=PASS")

        verify_empty_database(database)

        start_container(
            container,
            database,
            landing,
            checkpoints,
            original_mounts,
        )

        manifest["container_verified"] = True

        protected_after = capture_protected_state(
            original_database
        )

        if (
            protected_before["database"]
            != protected_after["database"]
        ):
            raise RuntimeError(
                "Protected database state changed"
            )

        if (
            protected_before["files"]
            != protected_after["files"]
        ):
            raise RuntimeError(
                "Protected file metadata changed"
            )

        if (
            protected_before["hashes"]
            != protected_after["hashes"]
        ):
            raise RuntimeError(
                "Protected file contents changed"
            )

        print("ORIGINAL_DATABASE_BASELINE=PASS")
        print("ORIGINAL_FILE_METADATA=PASS")
        print("ORIGINAL_FILE_CONTENTS=PASS")

        manifest["status"] = "READY"
        manifest["prepared_at"] = utc_now()

        write_manifest(
            manifest_path,
            manifest,
        )

        print("STREAM_STARTED=NO")
        print("DRILL_RESOURCES_RETAINED=YES")
        print("DRILL_PREPARATION=PASS")

        return 0

    except BaseException as error:

        manifest["status"] = "FAILED"
        manifest["failed_at"] = utc_now()

        write_manifest(
            manifest_path,
            manifest,
        )

        print(
            f"DRILL_PREPARATION_ERROR="
            f"{type(error).__name__}: {error}"
        )

        print("DRILL_RESOURCES_RETAINED=YES")
        print("DRILL_PREPARATION=FAIL")

        # Preserve partially created rehearsal resources
        # for inspection. Never automatically delete them.

        raise


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Prepare an isolated streaming "
            "incident rehearsal."
        )
    )

    parser.add_argument(
        "--prepare",
        action="store_true",
        required=True,
        help="Prepare and retain an isolated environment.",
    )

    parser.parse_args()

    return prepare()


if __name__ == "__main__":
    raise SystemExit(main())