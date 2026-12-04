from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


with DAG(
    dag_id="ETL_PARTS_BY_MODULE",
    start_date=datetime(2026, 12, 4),
    schedule=None,
    catchup=False,
) as dag:

    # 1. Call Spring Boot API
    ingest = BashOperator(
        task_id="INGEST_TO_POSTGRES",
        bash_command="""
            curl -f -X POST http://host.docker.internal:8085/api/mock/ingest
        """,
    )

    # 2. Run PySpark ETL
    transform = BashOperator(
        task_id="TRANSFORM_TO_CASSANDRA",
        bash_command="""
            set -e

            cd /opt/pdm-next

            export SPARK_MASTER_URL=spark://spark-master:7077
            export SPARK_LOCAL_HOSTNAME=airflow-airflow-worker-1
            export SPARK_DRIVER_HOST=airflow-airflow-worker-1
            export POSTGRES_URL=jdbc:postgresql://postgres-db:5432/vehicle_db
            export CASSANDRA_HOST=cassandra-db

            python pyspark-etl/jobs/parts_by_module.py
        """,
    )

    publish = BashOperator(
        task_id="PUBLISH_TO_KAFKA",
        retries=0,
        bash_command="""
            curl --fail-with-body --silent --show-error \
                -X POST http://host.docker.internal:8085/api/parts/publish
        """,
    )

    ingest >> transform >> publish