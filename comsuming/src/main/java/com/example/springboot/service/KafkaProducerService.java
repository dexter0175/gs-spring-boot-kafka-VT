package com.example.springboot.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaProducerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerService.class);
    
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    public void sendReplyB(String requestId, String replyMessage) {
        logger.info("Sending Reply B for request {}: {}", requestId, replyMessage);
        kafkaTemplate.send("event-b-reply-topic", requestId, replyMessage);
    }
    
    // This method is called by the consumer service but does nothing in the consumer app
    public void handleReplyB(String requestId, String replyMessage) {
        // No-op in consumer application
        logger.debug("handleReplyB called in consumer app - ignoring");
    }
}
