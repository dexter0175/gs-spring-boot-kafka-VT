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
         acknowledgment.acknowledge();

        try {
            logger.info("Received Event A: '{}' with requestId: '{}' from topic: '{}', partition: {}, offset: {} [Thread: {}]", 
                       eventA, requestId, topic, partition, offset, Thread.currentThread());
            
            // Sleep for 100 milliseconds as required
            Thread.sleep(100);
            
            // Create reply B
            String replyB = String.format("Reply-B for %s (processed at %d)", eventA, System.currentTimeMillis());
            
            // Send reply B to reply topic using the producer service
            kafkaProducerService.sendReplyB(requestId, replyB);
            logger.info("Sent Reply B: '{}' with requestId: '{}'", replyB, requestId);
            
            // Acknowledge the message
            
            logger.info("Event A processed and Reply B sent successfully for requestId: {}", requestId);
            
        } catch (Exception e) {
            logger.error("Error processing Event A with requestId: {}", requestId, e);
            // Don't acknowledge on error
        }
    }


}
