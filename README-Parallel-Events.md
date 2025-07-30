# Spring Boot Kafka Parallel Events Application

This Spring Boot application demonstrates a producer-consumer pattern where:
- **Producer**: Sends 10 Event A messages in parallel and waits for all Reply B responses
- **Consumer**: Listens for Event A messages and replies with Event B messages
- **Timing**: Measures and reports the total time for the complete round-trip

## Architecture

### Producer Application
- **Endpoint**: `GET /api/kafka/send-parallel-events`
- **Function**: Sends 10 Event A messages in parallel to `event-a-topic`
- **Waiting**: Uses CountDownLatch to wait for all 10 replies
- **Timing**: Measures total time from start to receiving all replies
- **Timeout**: 30 seconds timeout for safety

### Consumer Application
- **Listener**: Monitors `event-a-topic` for Event A messages
- **Processing**: Simulates 100ms processing time per message
- **Reply**: Sends Reply B to `event-b-reply-topic` and notifies producer directly
- **Acknowledgment**: Manual acknowledgment after successful processing

## Prerequisites

1. **Java 21** or higher
2. **Maven** or **Gradle**
3. **Docker** and **Docker Compose**

## Running the Application

### 1. Start Kafka Infrastructure

```bash
# Start Kafka, Zookeeper, and Kafka UI
docker-compose up -d

# Verify services are running
docker-compose ps
```

Services will be available at:
- **Kafka**: localhost:9093
- **Kafka UI**: http://localhost:8081
- **Zookeeper**: localhost:2182

### 2. Start the Spring Boot Application

Using Maven:
```bash
cd complete
./mvnw spring-boot:run
```

Using Gradle:
```bash
cd complete
./gradlew bootRun
```

The application will start on **port 8082**.

### 3. Test the Parallel Events

#### Health Check
```bash
curl http://localhost:8082/api/kafka/health
```

#### Send 10 Parallel Events
```bash
curl http://localhost:8082/api/kafka/send-parallel-events
```

Expected response:
```
Sent 10 events in parallel and received all replies. Total time: 150 ms
```

## Monitoring

### Application Logs
The application provides detailed logging:
- Event sending confirmation
- Event processing details
- Reply handling
- Total timing information

### Kafka UI
Access Kafka UI at http://localhost:8081 to monitor:
- Topics: `event-a-topic`, `event-b-reply-topic`
- Message flow
- Consumer groups
- Partition details

### Log Examples

**Producer logs:**
```
Starting to send 10 events in parallel at 1643723400000
Successfully sent event: Event-A-1 (RequestId: req-1) with key: req-1
Successfully sent event: Event-A-2 (RequestId: req-2) with key: req-2
...
Received reply B for request req-1: Reply-B for Event-A-1...
All 10 replies received! Total time: 145 ms
```

**Consumer logs:**
```
Received Event A: 'Event-A-1 (RequestId: req-1)' with requestId: 'req-1'
Sent Reply B: 'Reply-B for Event-A-1...' with requestId: 'req-1'
Event A processed and Reply B sent successfully for requestId: req-1
```

## Configuration

### Application Properties (application.yml)
- **Server Port**: 8082
- **Kafka Bootstrap Servers**: localhost:9093
- **Consumer Group**: spring-boot-consumer-group
- **Logging**: DEBUG level for Kafka components

### Kafka Topics
- **event-a-topic**: For Event A messages
- **event-b-reply-topic**: For Reply B messages
- **Auto-creation**: Enabled in Kafka configuration

## Performance Characteristics

- **Parallel Processing**: All 10 events sent simultaneously
- **Processing Time**: ~100ms per event (simulated)
- **Total Time**: Typically 150-200ms for complete round-trip
- **Concurrency**: Consumer configured with 3 concurrent threads
- **Reliability**: Manual acknowledgment ensures message processing

## Stopping the Application

1. Stop Spring Boot application: `Ctrl+C`
2. Stop Kafka infrastructure: `docker-compose down`

## Troubleshooting

### Common Issues

1. **Port conflicts**: Ensure ports 8082, 9093, 8081, 2182 are available
2. **Kafka not ready**: Wait a few seconds after `docker-compose up` before starting the app
3. **Topic creation**: Topics are auto-created, but you can create them manually if needed

### Manual Topic Creation
```bash
# Connect to Kafka container
docker exec -it kafka-demo bash

# Create topics
kafka-topics --create --topic event-a-topic --bootstrap-server localhost:29092 --partitions 3 --replication-factor 1
kafka-topics --create --topic event-b-reply-topic --bootstrap-server localhost:29092 --partitions 3 --replication-factor 1
```

### Viewing Messages
```bash
# View Event A messages
kafka-console-consumer --topic event-a-topic --from-beginning --bootstrap-server localhost:29092

# View Reply B messages
kafka-console-consumer --topic event-b-reply-topic --from-beginning --bootstrap-server localhost:29092
