#!/usr/bin/env python3
"""Lab 5B Job 00. Check readiness before running the Spark jobs."""

import sys
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import config


def check_project():
    generator = config.PROJECT_DIR / "event_generator.py"
    if not generator.is_file():
        raise FileNotFoundError(generator)

    landing = config.LANDING_DIR
    checkpoint = config.CHECKPOINT_DIR
    if landing.is_relative_to(checkpoint) or checkpoint.is_relative_to(landing):
        raise ValueError("Landing and checkpoint directories must be separate")

    missing = [key for key, value in config.get_database_config().items() if not value]
    if missing:
        raise ValueError("Missing database settings: " + ", ".join(missing))
    return f"Python {sys.version.split()[0]}, generator and database settings available"


def check_landing():
    landing = config.LANDING_DIR
    files = [p for p in landing.iterdir() if p.suffix == ".csv" and p.is_file()]
    if not files:
        return "No CSV files yet. The stream can wait for the first file."
    for path in files:
        with path.open("rb") as source:
            source.read(1)
    return f"{len(files)} CSV files opened for reading"


def check_checkpoints():
    # Work only inside a fresh directory, away from real query state.
    with TemporaryDirectory(dir=config.CHECKPOINT_DIR, prefix=".preflight-") as tmp:
        probe = Path(tmp) / "probe.tmp"
        probe.write_bytes(b"ok")
        saved = probe.rename(Path(tmp) / "probe")
        if saved.read_bytes() != b"ok":
            raise OSError("Checkpoint read-back failed")
    return "Created, wrote, renamed, read and removed a temporary probe"


def check_postgres():
    import psycopg

    with psycopg.connect(**config.get_database_config(), connect_timeout=5) as connection:
        with connection.transaction(force_rollback=True):
            connection.execute("SET LOCAL statement_timeout = '5s'")
            connection.execute("SET LOCAL TIME ZONE 'UTC'")
            connection.execute("CREATE TEMP TABLE preflight_probe (id integer PRIMARY KEY)")
            row = connection.execute(
                "INSERT INTO pg_temp.preflight_probe VALUES (1) RETURNING id"
            ).fetchone()
            if row != (1,):
                raise RuntimeError("Unexpected insert result")
    return "Temporary insert verified and rolled back"


def check_spark():
    from common.spark_session import build_spark_session, stop_spark_session

    spark = None
    try:
        spark = build_spark_session("Lab 5B - Preflight")
        if spark.version != "4.1.3":
            raise ValueError(f"Expected Spark 4.1.3, found {spark.version}")
        if spark.conf.get("spark.sql.session.timeZone") != "UTC":
            raise ValueError("Spark session must use UTC")
        if spark.range(1).count() != 1:
            raise RuntimeError("Unexpected Spark count")
        return f"Spark {spark.version}, {spark.sparkContext.master}, UTC, count verified"
    finally:
        stop_spark_session(spark)


def report_limits():
    # Docker with cgroup v2 exposes these quotas inside the container.
    root = Path("/sys/fs/cgroup")
    try:
        quota, period = (root / "cpu.max").read_text().split()
        memory = (root / "memory.max").read_text().strip()
        cpus = int(quota) / int(period)
        gib = int(memory) / (1024 ** 3)
    except (OSError, ValueError, ZeroDivisionError):
        print("[WARN] Cannot confirm both resource limits. Check docker inspect before timing.")
        return
    print(f"[INFO] Container limits: {cpus:g} CPUs, {gib:g} GiB RAM")
    if (cpus, gib) != (2, 4):
        print("[WARN] Limits differ from the lab baseline of 2 CPUs and 4 GiB.")


def main():
    print("LAB 5B - JOB 00 PREFLIGHT")
    if sys.version_info < (3, 10):
        print("[FAIL] Python 3.10 or newer is required")
        return 1

    try:
        print(f"[PASS] Project: {check_project()}")
    except (ValueError, FileNotFoundError) as exc:
        print(f"[FAIL] Project: {exc}")
        return 1

    report_limits()
    checks = [
        ("Landing", check_landing),
        ("Checkpoints", check_checkpoints),
        ("PostgreSQL", check_postgres),
        ("Spark", check_spark),
    ]
    failed = 0
    for name, check in checks:
        try:
            details = check()
        except Exception as exc:
            failed += 1
            # Database driver errors can include connection details.
            if name == "PostgreSQL":
                details = f"{type(exc).__name__}. Check psycopg, DB settings and TEMP access."
            else:
                details = f"{type(exc).__name__}: {exc}"
            print(f"[FAIL] {name}: {details}")
        else:
            print(f"[PASS] {name}: {details}")

    print(f"Passed: {1 + len(checks) - failed}  Failed: {failed}")
    print("RESULT: NOT READY" if failed else "RESULT: PREFLIGHT CHECKS PASSED")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
