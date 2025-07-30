package com.example.springboot.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerService.class);
    
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    
    @Autowired
    private KafkaProducerService kafkaProducerService;

    // Listen for Event A and reply with Event B
    @KafkaListener(
        topics = "event-a-topic",
        groupId = "event-consumer-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeEventA(
            @Payload String eventA,
            @Header(value = "kafka_receivedMessageKey", required = false) String requestId,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        try {
            logger.info("Received Event A: '{}' with requestId: '{}' from topic: '{}', partition: {}, offset: {}", 
                       eventA, requestId, topic, partition, offset);
            
            // Sleep for 10 milliseconds as required
            Thread.sleep(10);
            
            // Create reply B
            String replyB = String.format("Reply-B for %s (processed at %d)", eventA, System.currentTimeMillis());
            
            // Send reply B to reply topic using the producer service
            kafkaProducerService.sendReplyB(requestId, replyB);
            logger.info("Sent Reply B: '{}' with requestId: '{}'", replyB, requestId);
            
            // Acknowledge the message
            acknowledgment.acknowledge();
            
            logger.info("Event A processed and Reply B sent successfully for requestId: {}", requestId);
            
        } catch (Exception e) {
            logger.error("Error processing Event A with requestId: {}", requestId, e);
            // Don't acknowledge on error
        }
    }

    @KafkaListener(
        topics = "test-topic",
        groupId = "spring-boot-consumer-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeMessage(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        try {
            logger.info("Received message: '{}' from topic: '{}', partition: {}, offset: {}", 
                       message, topic, partition, offset);
            
            // Process your message here
            processMessage(message);
            
            // Manually acknowledge the message after successful processing
            acknowledgment.acknowledge();
            
            logger.info("Message processed and acknowledged successfully");
            
        } catch (Exception e) {
            logger.error("Error processing message: {}", message, e);
            // Don't acknowledge on error - message will be retried or sent to DLQ
        }
    }

    @KafkaListener(
        topics = "user-events",
        groupId = "spring-boot-consumer-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeUserEvents(
            @Payload String userEvent,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        try {
            logger.info("Received user event: '{}' from topic: '{}', partition: {}, offset: {}", 
                       userEvent, topic, partition, offset);
            
            // Process user event
            processUserEvent(userEvent);
            
            // Acknowledge the message
            acknowledgment.acknowledge();
            
            logger.info("User event processed and acknowledged successfully");
            
        } catch (Exception e) {
            logger.error("Error processing user event: {}", userEvent, e);
        }
    }

    private void processMessage(String message) {
        // Simulate some processing time
        try {
            Thread.sleep(1000);
            logger.info("Processing message: {}", message);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Processing interrupted", e);
        }
    }

    private void processUserEvent(String userEvent) {
        // Simulate user event processing
        try {
            Thread.sleep(500);
            logger.info("Processing user event: {}", userEvent);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("User event processing interrupted", e);
        }
    }
}
