# Updated Spring Boot Applications - Parallel Event Processing

This project contains two Spring Boot applications that demonstrate parallel event processing with Kafka:

## Applications

### 1. Producer Application (`producing/`)
- **Port**: 8082
- **Purpose**: Sends 10 Event A messages in parallel and waits for all Reply B responses
- **Endpoint**: `GET /api/kafka/send-parallel-events`
- **Features**:
  - Produces 10 Event A messages simultaneously
  - Waits for all Reply B responses
  - Measures and returns total processing time
  - Uses CountDownLatch for synchronization

### 2. Consumer Application (`comsuming/`)
- **Port**: 8083
- **Purpose**: Consumes Event A messages, sleeps for 2 seconds, and sends Reply B
- **Features**:
  - Listens to `event-a-topic`
  - Sleeps for 2 seconds per message (as required)
  - Sends Reply B to `event-b-reply-topic`
  - Processes messages concurrently

## Kafka Topics Used
- `event-a-topic`: Producer sends Event A messages here
- `event-b-reply-topic`: Consumer sends Reply B messages here

## How It Works

1. **Producer Flow**:
   - GET request to `/api/kafka/send-parallel-events`
   - Sends 10 Event A messages in parallel to `event-a-topic`
   - Listens for Reply B messages on `event-b-reply-topic`
   - Uses CountDownLatch to wait for all 10 replies
   - Returns total processing time

2. **Consumer Flow**:
   - Listens to `event-a-topic`
   - For each Event A message:
     - Sleeps for 2 seconds
     - Creates Reply B message
     - Sends Reply B to `event-b-reply-topic`

## Expected Behavior

Since the consumer processes each message with a 2-second delay, and messages are processed in parallel:
- **Sequential processing**: Would take ~20 seconds (10 messages × 2 seconds each)
- **Parallel processing**: Should take ~2 seconds (all messages processed simultaneously)

The total time reported should be close to 2 seconds, demonstrating the parallel processing capability.

## Running the Applications

### Prerequisites
1. Start Kafka using Docker Compose:
   ```bash
   docker-compose up -d
   ```

2. Wait for Kafka to be ready (check logs or Kafka UI at http://localhost:8081)

### Start Applications

1. **Start Consumer Application** (in one terminal):
   ```bash
   cd comsuming
   ./gradlew bootRun
   ```
   - Application will start on port 8083
   - Check health: http://localhost:8083/api/kafka/health

2. **Start Producer Application** (in another terminal):
   ```bash
   cd producing
   ./gradlew bootRun
   ```
   - Application will start on port 8082
   - Check health: http://localhost:8082/api/kafka/health

### Test the System

1. **Trigger Parallel Event Processing**:
   ```bash
   curl http://localhost:8082/api/kafka/send-parallel-events
   ```

2. **Expected Response**:
   ```
   Sent 10 events in parallel and received all replies. Total time: ~2000 ms
   ```

### Monitor with Kafka UI
- Access Kafka UI: http://localhost:8081
- View topics: `event-a-topic` and `event-b-reply-topic`
- Monitor message flow in real-time

## Key Implementation Details

### Producer Application
- Uses `CompletableFuture` for async message sending
- `CountDownLatch` for waiting on all replies
- Separate consumer group for Reply B messages
- Timeout handling (30 seconds)

### Consumer Application
- Uses `@KafkaListener` with manual acknowledgment
- Sleeps for exactly 2 seconds per message
- Sends replies using KafkaTemplate
- Proper error handling and logging

## Performance Notes

The system demonstrates true parallel processing:
- All 10 Event A messages are sent simultaneously
- Consumer processes them concurrently (Kafka partition parallelism)
- Total time ≈ 2 seconds (single message processing time)
- Not 20 seconds (which would indicate sequential processing)
