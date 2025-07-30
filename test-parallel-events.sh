#!/bin/bash

echo "=== Testing Parallel Event Processing ==="
echo

# Check if Kafka is running
echo "1. Checking Kafka availability..."
if ! curl -s http://localhost:8081 > /dev/null; then
    echo "❌ Kafka UI not accessible. Please start Kafka with: docker-compose up -d"
    exit 1
fi
echo "✅ Kafka is running"
echo

# Check Consumer Application
echo "2. Checking Consumer Application (port 8083)..."
if curl -s http://localhost:8083/api/kafka/health > /dev/null; then
    echo "✅ Consumer application is running"
    curl -s http://localhost:8083/api/kafka/health
else
    echo "❌ Consumer application not running. Please start with: cd comsuming && ./gradlew bootRun"
    exit 1
fi
echo

# Check Producer Application
echo "3. Checking Producer Application (port 8082)..."
if curl -s http://localhost:8082/api/kafka/health > /dev/null; then
    echo "✅ Producer application is running"
    curl -s http://localhost:8082/api/kafka/health
else
    echo "❌ Producer application not running. Please start with: cd producing && ./gradlew bootRun"
    exit 1
fi
echo

# Run the parallel event test
echo "4. Triggering parallel event processing..."
echo "Sending 10 Event A messages in parallel..."
echo

start_time=$(date +%s%3N)
response=$(curl -s http://localhost:8082/api/kafka/send-parallel-events)
end_time=$(date +%s%3N)

echo "Response: $response"
echo
echo "Total HTTP request time: $((end_time - start_time)) ms"
echo

echo "=== Test completed! ==="
echo
echo "Expected behavior:"
echo "- Total time should be around 2000ms (2 seconds)"
echo "- This demonstrates parallel processing (not 20 seconds sequential)"
echo
echo "Monitor Kafka topics at: http://localhost:8081"
echo "- event-a-topic: Contains the 10 Event A messages"
echo "- event-b-reply-topic: Contains the 10 Reply B messages"
