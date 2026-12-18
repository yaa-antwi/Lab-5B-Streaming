"""Shared functions for starting and stopping Spark sessions."""

from pyspark.sql import SparkSession


def build_spark_session(app_name, master=None):
    """Start Spark with the settings used by this project."""

    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )

    if master:
        builder = builder.master(master)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    return spark


def stop_spark_session(spark):
    """Stop the Spark session if one was created."""

    if spark is not None:
        spark.stop()