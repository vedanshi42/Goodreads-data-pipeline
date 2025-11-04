"""Spark session builder (placeholder)"""

from pyspark.sql import SparkSession


def get_spark(app_name='goodreads'):
    return SparkSession.builder.appName(app_name).getOrCreate()
