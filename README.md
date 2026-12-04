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
