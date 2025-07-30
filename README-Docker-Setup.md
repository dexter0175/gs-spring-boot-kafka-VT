# Docker Compose Setup - Parallel Event Processing

This project contains two Spring Boot applications containerized with Docker Compose for parallel event processing with Kafka.

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Producer App  │    │      Kafka      │    │  Consumer App   │
│   (Port 8082)   │◄──►│   (Port 9093)   │◄──►│   (Port 8083)   │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────────┐
                    │   Kafka UI      │
                    │   (Port 8081)   │
                    └─────────────────┘
```

## Services

### Infrastructure
- **Zookeeper**: Kafka coordination service (port 2182)
- **Kafka**: Message broker (port 9093)
- **Kafka UI**: Web interface for monitoring (port 8081)

### Applications
- **Producer App**: Sends 10 Event A messages in parallel, waits for Reply B (port 8082)
- **Consumer App**: Receives Event A, sleeps 2 seconds, sends Reply B (port 8083)

## Quick Start

### 1. Build and Run Everything
```bash
./build-and-run.sh
```

This script will:
- Build both Spring Boot applications inside Docker containers
- Start all services with Docker Compose
- Show you the service URLs

### 2. Manual Steps (Alternative)

#### Start Services (Docker builds Java automatically)
```bash
docker-compose up --build -d
```

The Dockerfiles use multi-stage builds to:
- Build the Java applications with Maven inside the container
- Create optimized runtime images with only the JAR files
- No need to pre-build locally

### 3. Test the System

#### Trigger Parallel Event Processing
```bash
curl http://localhost:8082/api/kafka/send-parallel-events
```

**Expected Response:**
```
Sent 10 events in parallel and received all replies. Total time: ~2000 ms
```

#### Check Service Health
```bash
# Producer health
curl http://localhost:8082/api/kafka/health

# Consumer health
curl http://localhost:8083/api/kafka/health
```

## Monitoring

### Kafka UI
- **URL**: http://localhost:8081
- **Features**: View topics, messages, consumer groups, and real-time metrics

### Application Logs
```bash
# View all logs
docker-compose logs -f

# View specific service logs
docker-compose logs -f producer-app
docker-compose logs -f consumer-app
docker-compose logs -f kafka
```

### Topics to Monitor
- `event-a-topic`: Contains the 10 Event A messages
- `event-b-reply-topic`: Contains the 10 Reply B messages

## Performance Expectations

### Parallel Processing Demonstration
- **Sequential Processing**: Would take ~20 seconds (10 messages × 2 seconds each)
- **Parallel Processing**: Takes ~2 seconds (all messages processed simultaneously)
- **Actual Result**: Total time should be close to 2000ms

### Key Metrics
- **Message Count**: 10 Event A → 10 Reply B
- **Processing Time**: 2 seconds per message (consumer sleep)
- **Total Time**: ~2 seconds (demonstrates parallelism)

## Configuration

### Docker Network
All services run on the `kafka-network` bridge network for internal communication.

### Kafka Configuration
- **Bootstrap Servers**: `kafka-demo:29092` (internal), `localhost:9093` (external)
- **Auto Topic Creation**: Enabled
- **Replication Factor**: 1 (single broker setup)

### Application Configuration
- **JDK Version**: OpenJDK 21
- **Spring Boot**: Latest version
- **Kafka Client**: Spring Kafka integration

## Troubleshooting

### Common Issues

#### Services Not Starting
```bash
# Check service status
docker-compose ps

# View startup logs
docker-compose logs kafka
docker-compose logs producer-app
docker-compose logs consumer-app
```

#### Connection Issues
```bash
# Restart services
docker-compose restart

# Rebuild and restart
docker-compose up --build --force-recreate
```

#### Port Conflicts
If ports are already in use, modify `docker-compose.yml`:
```yaml
ports:
  - "8084:8082"  # Change producer port
  - "8085:8083"  # Change consumer port
```

### Cleanup
```bash
# Stop all services
docker-compose down

# Remove volumes and networks
docker-compose down -v

# Remove images
docker-compose down --rmi all
```

## Development

### Making Changes
1. Modify application code
2. Rebuild: `./build-and-run.sh`
3. Or rebuild specific service: `docker-compose up --build producer-app`

### Adding New Services
1. Add service definition to `docker-compose.yml`
2. Ensure it's on the `kafka-network`
3. Configure Kafka bootstrap servers: `kafka-demo:29092`

## Testing Different Scenarios

### Load Testing
```bash
# Multiple parallel requests
for i in {1..5}; do
  curl http://localhost:8082/api/kafka/send-parallel-events &
done
wait
```

### Message Inspection
Use Kafka UI at http://localhost:8081 to:
- View message content
- Monitor consumer lag
- Check partition distribution
- Analyze throughput metrics

## Architecture Benefits

1. **Containerization**: Easy deployment and scaling
2. **Service Isolation**: Each component runs independently
3. **Network Isolation**: Internal communication via Docker network
4. **Monitoring**: Built-in Kafka UI for observability
5. **Scalability**: Easy to add more consumer instances
