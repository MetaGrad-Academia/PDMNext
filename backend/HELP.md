.\mvnw spring-boot:run

<http://localhost:8085/swagger-ui.html>

docker ps

docker exec -it kafk-broker1 bash

/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic parts-by-module --partitions 3 --replication-factor 1
