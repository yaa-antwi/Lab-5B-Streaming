"""Shared Spark session configuration for the shopper activity pipeline."""

from pyspark.sql import SparkSession


def build_spark_session(app_name):
    """Create a Spark session with consistent settings across jobs."""

    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark