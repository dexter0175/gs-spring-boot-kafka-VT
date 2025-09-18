package com.example.springboot.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import jakarta.annotation.PreDestroy;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class KafkaConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerService.class);

    private final ExecutorService vtExecutor = Executors.newVirtualThreadPerTaskExecutor();

    @Autowired
    private KafkaProducerService kafkaProducerService;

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

        // Acknowledge immediately so Kafka can commit offset and allow next message
        acknowledgment.acknowledge();

        vtExecutor.submit(() -> {
            try {
                logger.info("Received Event A: '{}' with requestId: '{}' from topic: '{}', partition: {}, offset: {} [Thread: {}]",
                        eventA, requestId, topic, partition, offset, Thread.currentThread());

                // Simulate processing time
                Thread.sleep(300);

                String replyB = String.format("Reply-B for %s (processed at %d)", eventA, System.currentTimeMillis());
                kafkaProducerService.sendReplyB(requestId, replyB);

                logger.info("Sent Reply B: '{}' with requestId: '{}'", replyB, requestId);
                logger.info("Event A processed and Reply B sent successfully for requestId: {}", requestId);

            } catch (Exception e) {
                logger.error("Error processing Event A with requestId: {}", requestId, e);
            }
        });
    }

    @PreDestroy
    public void shutdown() {
        vtExecutor.shutdown();
        logger.info("Virtual thread executor shut down");
    }
}
