#!/bin/bash

echo "===================================="
echo "Kafka Hot Partition Problem Demo"
echo "===================================="

echo ""
echo "1. Stopping any existing containers..."
docker-compose -f docker-compose-simple.yml down -v

echo ""
echo "2. Starting Kafka with KRaft mode..."
docker-compose -f docker-compose-simple.yml up -d

echo ""
echo "3. Waiting for Kafka to be ready..."
sleep 30

echo ""
echo "4. Checking Kafka status..."
docker logs kafka-hot-partition --tail 20

echo ""
echo "5. Starting Spring Boot application..."
echo ""
echo "===================================="
echo "Demo is ready!"
echo "===================================="
echo "- Kafka is running on localhost:9092"
echo "- Kafka UI is available at http://localhost:8080"
echo "- Spring Boot will run on port 8888"
echo "===================================="
echo ""

./mvnw spring-boot:run