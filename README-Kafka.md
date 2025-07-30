# Spring Boot Kafka Integration with Docker Compose

This project demonstrates how to integrate Apache Kafka with Spring Boot using ConcurrentKafkaListenerContainerFactory for consuming events.

## Architecture Overview

- **Zookeeper**: Coordination service for Kafka
- **Kafka**: Message broker
- **Kafka UI**: Web interface for managing Kafka topics and messages
- **Spring Boot Application**: Consumer and producer application

## Prerequisites

- Docker and Docker Compose
- Java 21+
- Maven

## Getting Started

### 1. Start Kafka Infrastructure

```bash
# Start Kafka, Zookeeper, and Kafka UI
docker-compose up -d

# Check if services are running
docker-compose ps
```

Services will be available at:
- Kafka: `localhost:9092`
- Zookeeper: `localhost:2181`
- Kafka UI: `http://localhost:8080`

### 2. Build and Run Spring Boot Application

```bash
# Navigate to the complete directory
cd complete

# Build the application
./mvnw clean package

# Run the application
./mvnw spring-boot:run
```

The Spring Boot application will start on port `8081`.

## Kafka Configuration

### ConcurrentKafkaListenerContainerFactory Configuration

The application uses `ConcurrentKafkaListenerContainerFactory` with the following features:

- **Concurrency**: 3 consumer threads per topic
- **Acknowledgment Mode**: Manual immediate acknowledgment
- **Error Handling**: Default error handler with retry mechanism
- **Consumer Group**: `spring-boot-consumer-group`

### Topics

The application listens to two topics:
- `test-topic`: General test messages
- `user-events`: User-specific events

## Testing the Application

### 1. Using REST API

#### Send a test message:
```bash
curl -X POST "http://localhost:8081/api/kafka/test"
```

#### Send a custom message:
```bash
curl -X POST "http://localhost:8081/api/kafka/send?topic=test-topic&message=Hello%20Kafka"
```

#### Send a message with key:
```bash
curl -X POST "http://localhost:8081/api/kafka/send-with-key?topic=test-topic&key=mykey&message=Hello%20with%20key"
```

#### Send a user event:
```bash
curl -X POST "http://localhost:8081/api/kafka/user-event?userId=user123&eventType=login"
```

### 2. Using Kafka UI

1. Open `http://localhost:8080` in your browser
2. Navigate to Topics
3. Create topics or send messages directly
4. Monitor consumer groups and message consumption

### 3. Using Kafka CLI (inside Docker container)

```bash
# Create a topic
docker exec -it kafka kafka-topics --create --topic my-topic --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1

# List topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Send messages
docker exec -it kafka kafka-console-producer --topic test-topic --bootstrap-server localhost:9092

# Consume messages
docker exec -it kafka kafka-console-consumer --topic test-topic --from-beginning --bootstrap-server localhost:9092
```

## Key Features

### Consumer Configuration
- **Manual Acknowledgment**: Messages are acknowledged only after successful processing
- **Concurrent Processing**: Multiple threads process messages simultaneously
- **Error Handling**: Failed messages are not acknowledged and can be retried
- **Offset Management**: Earliest offset reset for new consumer groups

### Producer Configuration
- **Idempotent Producer**: Prevents duplicate messages
- **Acknowledgment**: Waits for all replicas to acknowledge
- **Retries**: Automatic retry on failure

## Monitoring

### Application Logs
The application provides detailed logging for:
- Message consumption with topic, partition, and offset information
- Message processing status
- Error handling and acknowledgment

### Kafka UI Dashboard
- Topic management
- Consumer group monitoring
- Message browsing
- Cluster health

## Troubleshooting

### Common Issues

1. **Connection Refused**: Ensure Kafka is running and accessible on `localhost:9092`
2. **Consumer Group Issues**: Check consumer group configuration in `application.yml`
3. **Topic Not Found**: Topics are auto-created, but you can create them manually if needed

### Useful Commands

```bash
# Check Kafka logs
docker logs kafka

# Check Zookeeper logs
docker logs zookeeper

# Restart services
docker-compose restart

# Stop all services
docker-compose down
```

## Configuration Files

- `docker-compose.yml`: Kafka infrastructure setup
- `application.yml`: Spring Boot Kafka configuration
- `KafkaConfig.java`: Kafka beans configuration
- `KafkaConsumerService.java`: Message consumers with ConcurrentKafkaListenerContainerFactory
- `KafkaProducerService.java`: Message producers
- `KafkaController.java`: REST endpoints for testing

## Production Considerations

For production deployment, consider:
- Increasing replication factor
- Configuring proper security (SSL/SASL)
- Setting up monitoring and alerting
- Tuning consumer and producer configurations
- Implementing dead letter queues
- Setting up proper logging and metrics
