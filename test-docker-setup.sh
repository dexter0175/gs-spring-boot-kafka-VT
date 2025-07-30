#!/bin/bash

echo "=== Testing Docker Compose Setup ==="
echo

# Check if Docker Compose is running
echo "1. Checking Docker Compose services..."
if ! docker-compose ps | grep -q "Up"; then
    echo "❌ Docker Compose services not running. Please run: ./build-and-run.sh"
    exit 1
fi
echo "✅ Docker Compose services are running"
echo

# Check individual services
services=("producer-app" "consumer-app" "kafka-demo" "kafka-ui-demo")
for service in "${services[@]}"; do
    if docker-compose ps | grep "$service" | grep -q "Up"; then
        echo "✅ $service is running"
    else
        echo "❌ $service is not running"
    fi
done
echo

# Check service health endpoints
echo "2. Checking service health..."

# Producer health
if curl -s http://localhost:8082/api/kafka/health > /dev/null; then
    echo "✅ Producer app health check passed"
    producer_health=$(curl -s http://localhost:8082/api/kafka/health)
    echo "   Response: $producer_health"
else
    echo "❌ Producer app health check failed"
fi

# Consumer health
if curl -s http://localhost:8083/api/kafka/health > /dev/null; then
    echo "✅ Consumer app health check passed"
    consumer_health=$(curl -s http://localhost:8083/api/kafka/health)
    echo "   Response: $consumer_health"
else
    echo "❌ Consumer app health check failed"
fi

# Kafka UI
if curl -s http://localhost:8081 > /dev/null; then
    echo "✅ Kafka UI is accessible"
else
    echo "❌ Kafka UI is not accessible"
fi
echo

# Test parallel event processing
echo "3. Testing parallel event processing..."
echo "Sending 10 Event A messages in parallel..."
echo

start_time=$(date +%s%3N)
response=$(curl -s http://localhost:8082/api/kafka/send-parallel-events)
end_time=$(date +%s%3N)

echo "Response: $response"
echo "HTTP request time: $((end_time - start_time)) ms"
echo

# Show service URLs
echo "=== Service URLs ==="
echo "Producer App:    http://localhost:8082"
echo "Consumer App:    http://localhost:8083"
echo "Kafka UI:        http://localhost:8081"
echo "Kafka Broker:    localhost:9093"
echo

echo "=== Useful Commands ==="
echo "View logs:           docker-compose logs -f"
echo "View producer logs:  docker-compose logs -f producer-app"
echo "View consumer logs:  docker-compose logs -f consumer-app"
echo "Stop services:       docker-compose down"
echo "Restart services:    docker-compose restart"
echo

echo "=== Test completed! ==="
