"""Configure the Spark session and dependencies shared by ETL jobs."""

import os
import subprocess
from pathlib import Path

os.environ["JAVA_TOOL_OPTIONS"] = "-Duser.timezone=Asia/Kolkata"

from pyspark import SparkContext
from pyspark.sql import SparkSession


SPARK_MASTER = os.environ.get("SPARK_MASTER_URL", "spark://localhost:7077")


def get_host_ip():
    override = os.environ.get("HOST_IP")
    if override:
        return override
    if os.name != "nt":
        raise RuntimeError("Set HOST_IP when running outside Windows.")

    result = subprocess.run(
        [
            "powershell.exe",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$ErrorActionPreference = 'Stop'; "
            "Get-NetIPAddress -AddressFamily IPv4 "
            "-InterfaceAlias 'vEthernet (WSL*' | "
            "Where-Object { $_.AddressState -eq 'Preferred' } | "
            "Select-Object -ExpandProperty IPAddress",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Unable to detect WSL host IP: {result.stderr.strip()}")
    addresses = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if len(addresses) != 1:
        raise RuntimeError(
            f"Expected one WSL adapter IPv4 address, found {addresses}. Set HOST_IP explicitly."
        )
    return addresses[0]


HOST_IP = os.environ.get("HOST_IP")
if not all(
    os.environ.get(name)
    for name in ("SPARK_DRIVER_HOST", "CASSANDRA_HOST", "POSTGRES_URL")
):
    HOST_IP = HOST_IP or get_host_ip()

# Address the executors use to reach the driver. Set it when the driver itself runs
# in a container (e.g. Airflow) on the Spark network.
SPARK_DRIVER_HOST = os.environ.get("SPARK_DRIVER_HOST") or HOST_IP

# Override these when the job runs inside the Docker network (e.g. from Airflow).
CASSANDRA_HOST = os.environ.get("CASSANDRA_HOST") or HOST_IP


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
