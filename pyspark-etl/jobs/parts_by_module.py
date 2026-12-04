"""Run in a fresh notebook kernel against the Dockerized Spark standalone cluster.

Dependencies are loaded from the sibling jars/ directory and shipped to the
executors.
The Spark master defaults to spark://localhost:7077 (override with SPARK_MASTER_URL).
The write payload uses Cassandra column names; internal PostgreSQL IDs are omitted.
"""

import os
from pathlib import Path

os.environ["JAVA_TOOL_OPTIONS"] = "-Duser.timezone=Asia/Kolkata"

from pyspark import SparkContext
from pyspark.sql import SparkSession, functions as F


SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://localhost:7077")
# LAN IP of the Windows host, reachable from both Windows and the Docker containers
# (host.docker.internal resolves to an unreachable address on Windows).
# ipconfig output for the vEthernet (WSL (Hyper-V firewall)) interface shows 192.168.48.1
HOST_IP = "192.168.48.1"

# Address the executors use to reach the driver. Set it when the driver itself runs
# in a container (e.g. Airflow) on the Spark network.
SPARK_DRIVER_HOST = os.environ.get("SPARK_DRIVER_HOST", HOST_IP)

# Override these when the job runs inside the Docker network (e.g. from Airflow).
CASSANDRA_HOST = os.environ.get("CASSANDRA_HOST", HOST_IP)


def create_spark():
    if SparkContext._gateway is not None:
        raise RuntimeError(
            "Run this script in a fresh Python process, or restart the notebook "
            "kernel, to load the PostgreSQL and Cassandra dependencies."
        )

    jar_dir = Path(__file__).resolve().parent.parent / "jars"
    if not jar_dir.is_dir():
        raise FileNotFoundError(f"JAR directory not found: {jar_dir}")
    jdbc_jar = jar_dir / "postgresql-42.7.15.jar"
    cassandra_dir = jar_dir / "cassandra-deps" / "lib"
    required_jars = [
        jdbc_jar,
        cassandra_dir / "spark-cassandra-connector_2.12-3.5.1.jar",
        cassandra_dir / "spark-cassandra-connector-driver_2.12-3.5.1.jar",
    ]
    for jar in required_jars:
        if not jar.is_file():
            raise FileNotFoundError(f"Required dependency JAR not found: {jar}")

    # Use Spark's own Scala and SLF4J versions.
    cassandra_jars = sorted(
        jar for jar in cassandra_dir.glob("*.jar")
        if not jar.name.startswith(("scala-library-", "scala-reflect-", "slf4j-api-"))
    )
    classpath = os.pathsep.join(str(jar) for jar in [jdbc_jar, *cassandra_jars])

    # The executors run in Docker and don't have these JARs, so the driver ships them.
    cluster_jars = ",".join(
        jar.as_uri() for jar in [jdbc_jar, *cassandra_jars]
    )

    return (
        SparkSession.builder
        .appName("PDMNext")
        .master(SPARK_MASTER)
        .config("spark.driver.extraClassPath", classpath)
        .config("spark.jars", cluster_jars)
        # Executors in Docker call back to the driver running on the host.
        .config("spark.driver.host", SPARK_DRIVER_HOST)
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.port", "40000")
        .config("spark.blockManager.port", "40001")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=Asia/Kolkata")
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .config("spark.cassandra.connection.host", CASSANDRA_HOST)
        .config("spark.cassandra.connection.port", "9042")
        .config("spark.cassandra.connection.localDC", "datacenter1")
        .getOrCreate()
    )


POSTGRES_URL = os.environ.get("POSTGRES_URL", f"jdbc:postgresql://{HOST_IP}:5433/vehicle_db")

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