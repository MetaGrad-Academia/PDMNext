# Meta Data

Dockge - <http://localhost:5001/>
Kafdrop - <http://localhost:9000/>
Spark UI -<http://localhost:9090/>
Airflow - <http://localhost:8080/dags>

## Airflow ETL network

The Airflow worker joins both its default network (Redis and Airflow's metadata
database) and the existing `spark-network` (Spark, PostgreSQL and Cassandra).
Start the Spark stack first so `spark-network` exists.

After changing the worker mounts or networks, run from the repository root:

```powershell
docker compose -f .\deployment\stacks\airflow\compose.yaml up -d --no-deps --force-recreate airflow-worker
docker exec airflow-airflow-worker-1 getent hosts spark-master postgres-db cassandra-db
docker exec spark-worker-1 getent hosts airflow-airflow-worker-1
```

Verify name resolution in both directions before retrying the ETL. DNS resolution
alone does not verify TCP connectivity.

## Parts ETL workflow

[ETL_PARTS_BY_MODULE](../airflow-orch/dags/etl_parts_by_module.py) runs
`INGEST_TO_POSTGRES` -> `TRANSFORM_TO_CASSANDRA` -> `PUBLISH_TO_KAFKA`.
Publishing calls `POST /api/parts/publish` only after the transform succeeds and
waits for the API response, which reports the Kafka-acknowledged record count.
The endpoint publishes all parts in Cassandra, not only those from the current
ETL run. Automatic retries are disabled for this task: published events are not
rolled back on failure, and manually rerunning it can publish duplicates.
