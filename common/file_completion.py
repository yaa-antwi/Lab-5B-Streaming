"""Inspect file delivery and committed streaming progress.

The inspection is read-only. It uses the existing Spark file-source
checkpoint and PostgreSQL batch history.

Designed for the single file source used by the shopper event stream.
"""

import argparse
import json
import os
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import UUID

import psycopg


def read_log(path: Path):
    """Read a supported Spark checkpoint log."""

    with path.open(encoding="utf-8") as stream:

        version = stream.readline().strip()

        if version != "v1":
            raise ValueError(
                f"Unsupported checkpoint format in {path}"
            )

        for line in stream:
            if line.strip():
                yield json.loads(line)


def source_offset(checkpoint: Path, batch_id: int) -> int:
    """Find the file-source offset for a completed Spark batch."""

    path = checkpoint / "offsets" / str(batch_id)

    entries = list(read_log(path))

    if (
        len(entries) != 2
        or not isinstance(entries[1], dict)
        or "logOffset" not in entries[1]
    ):
        raise ValueError(
            "Expected a single Spark file-source offset"
        )

    offset = int(entries[1]["logOffset"])

    if offset < 0:
        raise ValueError(
            "Invalid file-source offset"
        )

    return offset


def completed_files(
    checkpoint: Path,
    landing: Path,
    limit: int,
) -> dict[str, int]:
    """Read files covered by the committed source offset.

    Start from the latest applicable compacted log and include
    subsequent source entries up to the committed offset.
    """

    directory = checkpoint / "sources" / "0"

    if not directory.is_dir():
        raise FileNotFoundError(
            f"File-source checkpoint not found: {directory}"
        )

    compact = max(
        (
            int(path.stem)
            for path in directory.glob("*.compact")
            if path.stem.isdecimal()
            and int(path.stem) <= limit
        ),
        default=-1,
    )

    files = {}
    seen_offsets = set()

    for number in range(max(0, compact), limit + 1):

        filename = (
            f"{number}.compact"
            if number == compact
            else str(number)
        )

        log_path = directory / filename

        for entry in read_log(log_path):

            index = int(entry["batchId"])

            if not 0 <= index <= number:
                raise ValueError(
                    f"Invalid file-source offset in {log_path}"
                )

            location = urlsplit(entry["path"])

            if location.scheme not in ("", "file"):
                raise ValueError(
                    "Only local file-source checkpoints are supported"
                )

            path = Path(
                unquote(location.path)
            )

            if path.parent != landing:
                raise ValueError(
                    f"Unexpected checkpoint source directory: {path}"
                )

            if path.name in files:
                raise ValueError(
                    f"Repeated checkpoint source path: {path.name}"
                )

            files[path.name] = int(entry["timestamp"])

            seen_offsets.add(index)

    if seen_offsets != set(range(limit + 1)):
        raise RuntimeError(
            "Incomplete file-source checkpoint history"
        )

    return files


def database_progress(connection, query_id: UUID):
    """Read committed PostgreSQL progress for the current query."""

    with connection.cursor() as cursor:

        cursor.execute("""
            SELECT
                count(*),
                min(batch_id),
                max(batch_id),
                sum(source_rows),
                bool_and(
                    source_rows =
                        new_events
                        + duplicate_rows
                        + conflicting_rows
                        + quarantined_rows
                )
            FROM streaming.processed_batches
            WHERE query_id = %s
        """, (query_id,))

        result = cursor.fetchone()

    count, first, last, rows, balanced = result

    if count == 0:
        raise RuntimeError(
            "No database batches found for the checkpoint query"
        )

    if first != 0 or last != count - 1:
        raise RuntimeError(
            "Database batch history contains gaps"
        )

    if not balanced:
        raise RuntimeError(
            "Database batch reconciliation failed"
        )

    return {
        "batch_count": count,
        "latest_batch": last,
        "source_rows": int(rows),
    }


def inspect_delivery(
    connection,
    landing: Path,
    checkpoint: Path,
    pattern: str = "events_*.csv",
):
    """Return completed and outstanding file deliveries.

    A source entry is considered complete only when supported by
    both the Spark commit history and PostgreSQL batch history.
    """

    landing = Path(landing).resolve(strict=True)

    checkpoint = Path(checkpoint).resolve(strict=True)

    if not landing.is_dir() or not checkpoint.is_dir():
        raise NotADirectoryError(
            "Landing and checkpoint paths must be directories"
        )

    if (
        landing == checkpoint
        or landing in checkpoint.parents
        or checkpoint in landing.parents
    ):
        raise ValueError(
            "Landing and checkpoint directories must be separate"
        )

    metadata = json.loads(
        (checkpoint / "metadata").read_text(
            encoding="utf-8"
        )
    )

    query_id = UUID(metadata["id"])

    commits = checkpoint / "commits"

    latest_commit = max(
        (
            int(path.name)
            for path in commits.iterdir()
            if path.is_file()
            and path.name.isdecimal()
        ),
        default=None,
    )

    if latest_commit is None:
        raise RuntimeError(
            "No committed Spark batches were found"
        )

    database = database_progress(
        connection,
        query_id,
    )

    if database["latest_batch"] < latest_commit:
        raise RuntimeError(
            "Spark progress exceeds committed database progress"
        )

    limit = source_offset(
        checkpoint,
        latest_commit,
    )

    completed = completed_files(
        checkpoint,
        landing,
        limit,
    )

    landed = {
        path.name: path.stat().st_mtime_ns // 1_000_000
        for path in landing.glob(pattern)
        if path.is_file()
    }

    # A completed file should retain its original modification
    # timestamp while it remains in the landing directory.

    for name, timestamp in completed.items():

        if name not in landed:
            raise RuntimeError(
                f"Previously committed file is missing: {name}"
            )

        if landed[name] != timestamp:
            raise RuntimeError(
                f"Previously committed file was modified: {name}"
            )

    pending = {
        name: timestamp
        for name, timestamp in landed.items()
        if name not in completed
    }

    if len(completed) + len(pending) != len(landed):
        raise RuntimeError(
            "File delivery reconciliation failed"
        )

    return {
        "query_id": str(query_id),
        "spark_batch": latest_commit,
        "database_batch": database["latest_batch"],
        "database_batches": database["batch_count"],
        "database_rows": database["source_rows"],
        "source_offset": limit,
        "landed": len(landed),
        "completed": len(completed),
        "pending": pending,
    }


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Inspect shopper event file completion."
    )

    parser.add_argument(
        "--landing-dir",
        type=Path,
        default=os.environ.get("LANDING_DIR"),
        help="Directory containing completed source CSV files.",
    )

    parser.add_argument(
        "--checkpoint-dir",
        type=Path,
        default=os.environ.get("CHECKPOINT_DIR"),
        help="Root directory containing streaming checkpoints.",
    )

    parser.add_argument(
        "--query-name",
        default="shopper_events",
        help="Streaming query checkpoint directory name.",
    )

    parser.add_argument(
        "--file-pattern",
        default="events_*.csv",
        help="Source file pattern used by the streaming job.",
    )

    args = parser.parse_args()

    if args.landing_dir is None:
        parser.error(
            "LANDING_DIR or --landing-dir is required"
        )

    if args.checkpoint_dir is None:
        parser.error(
            "CHECKPOINT_DIR or --checkpoint-dir is required"
        )

    return args


def main():
    args = parse_arguments()

    checkpoint = (
        args.checkpoint_dir / args.query_name
    )

    with psycopg.connect(
        connect_timeout=5,
        autocommit=True,
        application_name="file_completion_inspection",
    ) as connection:

        connection.execute(
            "SET default_transaction_read_only = on"
        )

        connection.execute(
            "SET statement_timeout = '10s'"
        )

        result = inspect_delivery(
            connection=connection,
            landing=args.landing_dir,
            checkpoint=checkpoint,
            pattern=args.file_pattern,
        )

    print("FILE COMPLETION INSPECTION")

    print("Query ID:", result["query_id"])

    print(
        "Latest Spark commit:",
        result["spark_batch"],
    )

    print(
        "Latest database batch:",
        result["database_batch"],
    )

    print(
        "Committed database batches:",
        result["database_batches"],
    )

    print(
        "Committed source occurrences:",
        result["database_rows"],
    )

    print(
        "Committed source offset:",
        result["source_offset"],
    )

    print(
        "Physical landing files:",
        result["landed"],
    )

    print(
        "Completed files:",
        result["completed"],
    )

    print(
        "Outstanding files:",
        len(result["pending"]),
    )

    if result["pending"]:

        print("\nOUTSTANDING FILES")

        for name, timestamp in sorted(
            result["pending"].items()
        ):
            print(
                f"FILE={name} "
                f"MODIFIED_EPOCH_MS={timestamp}"
            )

    print("\nFILE_RECONCILIATION=PASS")

    if result["spark_batch"] == result["database_batch"]:
        print("BATCH_ALIGNMENT=PASS")
    else:
        print("BATCH_ALIGNMENT=PENDING_SPARK_COMMIT")

    if result["pending"]:
        print("DELIVERY_STATE=PENDING")
    else:
        print("DELIVERY_STATE=CURRENT")


if __name__ == "__main__":
    main()