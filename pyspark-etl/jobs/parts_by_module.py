"""Run in a fresh notebook kernel against the Dockerized Spark standalone cluster.

Spark setup is provided by spark_session; dependencies are loaded from the sibling
jars/ directory and shipped to the executors.
The Spark master defaults to spark://localhost:7077 (override with SPARK_MASTER_URL).
HOST_IP defaults to the Windows WSL virtual adapter's IPv4 address when a network
address is missing. Outside Windows, set HOST_IP or supply SPARK_DRIVER_HOST,
CASSANDRA_HOST and POSTGRES_URL explicitly.
The write payload uses Cassandra column names; internal PostgreSQL IDs are omitted.
"""

import os

from spark_session import HOST_IP, create_spark
from pyspark.sql import functions as F


POSTGRES_URL = os.environ.get("POSTGRES_URL") or f"jdbc:postgresql://{HOST_IP}:5433/vehicle_db"

POSTGRES_OPTIONS = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver"
}


def read_postgres_table(spark, table_name):
    return (
        spark.read
        .format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", f"pdm_core.{table_name}")
        .options(**POSTGRES_OPTIONS)
        .load()
    )


def run_etl(spark):
    # 1. Extract from PostgreSQL
    module_df = read_postgres_table(spark, "module")
    bom_df = read_postgres_table(spark, "bill_of_material")
    bom_item_df = read_postgres_table(spark, "bom_item")
    part_df = read_postgres_table(spark, "part")


    # 2. Transform
    parts_by_module_df = (
        module_df.alias("m")

        # Module -> BOM
        .join(
            bom_df.alias("b"),
            F.col("m.module_id") == F.col("b.module_id"),
            "inner"
        )

        # BOM -> BOM Item
        .join(
            bom_item_df.alias("bi"),
            F.col("b.bom_id") == F.col("bi.bom_id"),
            "inner"
        )

        # BOM Item -> Part
        .join(
            part_df.alias("p"),
            F.col("bi.part_id") == F.col("p.part_id"),
            "inner"
        )

        # Select columns required by Cassandra
        .select(
            F.col("m.module_id"),
            F.col("m.module_number"),
            F.col("m.module_name"),

            F.col("b.bom_id"),
            F.col("b.bom_number"),
            F.col("b.version").alias("bom_version"),

            F.col("p.part_id"),
            F.col("p.part_number"),
            F.col("p.part_name"),
            F.col("p.revision"),

            F.col("bi.position_number"),
            F.col("bi.quantity"),
            F.col("bi.unit_of_measure")
        )

        # Prevent accidental duplicate rows
        .dropDuplicates([
            "module_id",
            "bom_id",
            "part_id",
            "position_number"
        ])
    )


    # 3. Validate before writing
    parts_by_module_df = (
        parts_by_module_df
        .drop("module_id", "bom_id", "part_id")
        .withColumnRenamed("revision", "part_revision")
    )

    parts_by_module_df.printSchema()
    parts_by_module_df.show(20, truncate=False)

    print(
        "Rows to write:",
        parts_by_module_df.count()
    )


    # 4. Load into Cassandra
    (
        parts_by_module_df.write
        .format("org.apache.spark.sql.cassandra")
        .mode("append")
        .option("keyspace", "pdm_next")
        .option("table", "parts_by_module")
        .save()
    )

    print("Successfully written to pdm_next.parts_by_module")


if __name__ == "__main__":
    spark = create_spark()
    try:
        run_etl(spark)
    finally:
        spark.stop()