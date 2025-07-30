package com.example.springboot.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class KafkaProducerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerService.class);
    
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    
    // Store pending requests waiting for replies
    private final ConcurrentHashMap<String, CountDownLatch> pendingRequests = new ConcurrentHashMap<>();
    private final AtomicLong requestIdCounter = new AtomicLong(0);

    public long sendEventsInParallelAndWaitForReplies(int numberOfEvents) {
        long startTime = System.currentTimeMillis();
        logger.info("Starting to send {} events in parallel at {}", numberOfEvents, startTime);
        
        CountDownLatch allRepliesReceived = new CountDownLatch(numberOfEvents);
        
        // Send events in parallel
        for (int i = 0; i < numberOfEvents; i++) {
            String requestId = "req-" + requestIdCounter.incrementAndGet();
            String eventA = String.format("Event-A-%d (RequestId: %s)", i + 1, requestId);
            
            // Store the latch for this request
            pendingRequests.put(requestId, allRepliesReceived);
            
            // Send event asynchronously
            CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send("event-a-topic", requestId, eventA);
            
            future.whenComplete((result, exception) -> {
                if (exception == null) {
                    logger.info("Successfully sent event: {} with key: {}", eventA, requestId);
                } else {
                    logger.error("Failed to send event: {} with key: {}", eventA, requestId, exception);
                    // If sending fails, count down the latch to avoid hanging
                    allRepliesReceived.countDown();
                    pendingRequests.remove(requestId);
                }
            });
        }
        
        try {
            // Wait for all replies with a timeout of 30 seconds
            boolean allReceived = allRepliesReceived.await(30, TimeUnit.SECONDS);
            long endTime = System.currentTimeMillis();
            long totalTime = endTime - startTime;
            
            if (allReceived) {
                logger.info("All {} replies received! Total time: {} ms", numberOfEvents, totalTime);
            } else {
                logger.warn("Timeout waiting for all replies. Total time: {} ms", totalTime);
            }
            
            return totalTime;
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Interrupted while waiting for replies", e);
            return System.currentTimeMillis() - startTime;
        } finally {
            // Clean up any remaining pending requests
            pendingRequests.clear();
        }
    }
    
    public void handleReplyB(String requestId, String replyMessage) {
        logger.info("Received reply B for request {}: {}", requestId, replyMessage);
        
        CountDownLatch latch = pendingRequests.remove(requestId);
        if (latch != null) {
            latch.countDown();
            logger.info("Reply processed for request: {}. Remaining: {}", requestId, latch.getCount());
        } else {
            logger.warn("Received reply for unknown request: {}", requestId);
        }
    }
}
