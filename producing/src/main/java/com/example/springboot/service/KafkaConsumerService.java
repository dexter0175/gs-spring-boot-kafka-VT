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

    // Listen for Reply B messages from the consumer application
    @KafkaListener(
        topics = "event-b-reply-topic",
        groupId = "producer-reply-consumer-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeReplyB(
            @Payload String replyB,
            @Header(value = "kafka_receivedMessageKey", required = false) String requestId,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        try {
            logger.info("Received Reply B: '{}' with requestId: '{}' from topic: '{}', partition: {}, offset: {}", 
                       replyB, requestId, topic, partition, offset);
            
            // Notify the producer service that we received a reply
            kafkaProducerService.handleReplyB(requestId, replyB);
            
            // Acknowledge the message
            acknowledgment.acknowledge();
            
            logger.info("Reply B processed successfully for requestId: {}", requestId);
            
        } catch (Exception e) {
            logger.error("Error processing Reply B with requestId: {}", requestId, e);
            // Don't acknowledge on error
        }
    }

}
