# PDMNext

data layer for product data management

PDMNext/
│
├── backend/ # Spring Boot project
│ ├── src/
│ │ ├── main/
│ │ │ ├── java/
│ │ │ └── resources/
│ │ └── test/
│ ├── pom.xml
│ ├── mvnw
│ ├── mvnw.cmd
│ └── Dockerfile
│
├── spark/ # PySpark jobs
├── airflow/ # Airflow DAGs
├── kafka/ # Kafka configurations
├── database/ # SQL and CQL scripts
├── docker/ # Docker Compose
└── README.md

## Spark driver and worker connections

The ETL job runs on the Windows host. Its Python process starts the Spark driver
JVM, while the master and workers run in Docker.

```mermaid
flowchart LR
    subgraph host["Windows host"]
        job["parts_by_module.py<br/>Python ETL program"]
        driver["Spark driver JVM<br/>Advertised address: HOST_IP<br/>RPC: 40000 | Block manager: 40001"]
        job -->|"PySpark / Py4J"| driver
    end

    subgraph docker["Docker: spark-network"]
        master["Spark master<br/>spark-master:7077"]
        worker1["spark-worker-1"]
        worker2["spark-worker-2"]
        executor1["Executor JVM on worker 1"]
        executor2["Executor JVM on worker 2"]
        worker1 -->|"Register and heartbeat"| master
        worker2 -->|"Register and heartbeat"| master
        master -->|"Allocate executors"| worker1
        master -->|"Allocate executors"| worker2
        worker1 -->|"Launch"| executor1
        worker2 -->|"Launch"| executor2
    end

    driver -->|"Register application via localhost:7077<br/>Docker published master port"| master
    executor1 -->|"Connect back to HOST_IP:40000<br/>Fetch driver blocks via HOST_IP:40001"| driver
    executor2 -->|"Connect back to HOST_IP:40000<br/>Fetch driver blocks via HOST_IP:40001"| driver
```

- [Spark session configuration](pyspark-etl/jobs/spark_session.py) detects `HOST_IP`
  from the Windows WSL virtual adapter unless explicitly overridden.
- `SPARK_DRIVER_HOST` overrides the driver's advertised address; otherwise it uses
  `HOST_IP`. Executors connect to this address, not to the Python process directly.
- The driver binds to `0.0.0.0`, but advertises a reachable host address. Docker
  executors must be able to reach that address on TCP ports `40000` and `40001`;
  Windows Firewall must allow the connections. IP detection alone does not prove
  connectivity.
- `localhost` works for the host-to-master connection through the published port.
  Inside an executor container, `localhost` refers to that container, not Windows.
- ALIVE workers only confirm their connection to the master. Executor-to-driver
  connectivity and available worker resources must also be checked.

## Branch Standards

<type>/<short-description>

main → Stable code.
feature/_→ New functionality.
bugfix/_ → Bug fixes.
refactor/_→ Code improvements.
build/_ → Docker and dependency changes.

Prefix Purpose Example
feature/ New functionality feature/vehicle-ingestion
bugfix/ Fix bugs bugfix/spark-connection
hotfix/ Urgent production fixes hotfix/api-failure
refactor/ Code restructuring refactor/ingestion-service
docs/ Documentation docs/update-readme
test/ Testing test/ingestion-api
chore/ Maintenance chore/update-gitignore
build/ Build configuration build/docker-setup
ci/ CI/CD changes ci/github-actions
perf/ Performance improvements perf/spark-optimization
release/ Release preparation release/v1.0.0

## Commit Standards

<type>(<scope>): <description>

Prefix Purpose Example
feat New feature feat: add vehicle ingestion API
fix Bug fix fix: resolve Spark connection issue
docs Documentation changes docs: update README
style Code formatting style: format Java classes
refactor Code restructuring without behavior changes refactor: simplify ingestion service
perf Performance improvements perf: optimize Spark joins
test Add or update tests test: add ingestion API unit tests
build Build system or dependencies build: update Maven dependencies
ci CI/CD configuration ci: add GitHub Actions workflow
chore Maintenance tasks chore: update gitignore
revert Revert previous commit revert: remove Kafka configuration
