
"""Shared configuration for the Lab 5B streaming project."""

import os
from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[1]


def project_path(environment_name, default_path):
    """Resolve a configured path relative to the project root."""
    configured_path = Path(
        os.getenv(environment_name, str(default_path))
    ).expanduser()

    if not configured_path.is_absolute():
        configured_path = PROJECT_DIR / configured_path

    return configured_path.resolve()


# Project directories
COMMON_DIR = PROJECT_DIR / "common"
JOBS_DIR = PROJECT_DIR / "jobs"

LANDING_DIR = project_path(
    "LANDING_DIR", PROJECT_DIR / "landing"
)

CHECKPOINT_DIR = project_path(
    "CHECKPOINT_DIR", PROJECT_DIR / "checkpoints"
)

LOG_DIR = PROJECT_DIR / "logs"
REPORTS_DIR = PROJECT_DIR / "reports"


# PostgreSQL connection settings
PGHOST = os.getenv("PGHOST", "db")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGDATABASE = os.getenv("PGDATABASE", "kloudkart")
PGUSER = os.getenv("PGUSER", "kloudkart")
PGPASSWORD = os.getenv("PGPASSWORD", "")


def get_database_config():
    """Return PostgreSQL connection settings."""
    return {
        "host": PGHOST,
        "port": PGPORT,
        "dbname": PGDATABASE,
        "user": PGUSER,
        "password": PGPASSWORD,
    }


# Spark resource settings
SPARK_CPUS = os.getenv("SPARK_CPUS", "2")
SPARK_MEM_LIMIT = os.getenv("SPARK_MEM_LIMIT", "4g")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "2g")
SPARK_UI_PORT = int(os.getenv("SPARK_UI_PORT", "4040"))


def get_spark_resource_config():
    """Return configured Spark resource limits."""
    return {
        "cpus": SPARK_CPUS,
        "memory_limit": SPARK_MEM_LIMIT,
        "driver_memory": SPARK_DRIVER_MEMORY,
        "ui_port": SPARK_UI_PORT,
    }
