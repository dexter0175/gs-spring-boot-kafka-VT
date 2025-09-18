package com.example.springboot.service;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class KafkaConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerService.class);

    private final ExecutorService vtExecutor = Executors.newVirtualThreadPerTaskExecutor();

    @Autowired
    private KafkaProducerService kafkaProducerService;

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

        // Acknowledge right away so Kafka commits the offset
        acknowledgment.acknowledge();

        vtExecutor.submit(() -> {
            try {
                logger.info("Received Reply B: '{}' with requestId: '{}' from topic: '{}', partition: {}, offset: {} [Thread: {}]",
                        replyB, requestId, topic, partition, offset, Thread.currentThread());

                kafkaProducerService.handleReplyB(requestId, replyB);

                logger.info("Reply B processed successfully for requestId: {}", requestId);

            } catch (Exception e) {
                logger.error("Error processing Reply B with requestId: {}", requestId, e);
            }
        });
    }

    @PreDestroy
    public void shutdown() {
        vtExecutor.shutdown();
        logger.info("Virtual thread executor shut down");
    }
}
