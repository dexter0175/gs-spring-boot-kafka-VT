package com.example.springboot.controller;

import com.example.springboot.service.KafkaProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/kafka")
public class KafkaController {

    @Autowired
    private KafkaProducerService kafkaProducerService;

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Kafka service is running!");
    }

    @GetMapping("/send-parallel-events")
    public ResponseEntity<String> sendParallelEvents(@RequestParam(defaultValue = "100") int count) {
        long totalTime = kafkaProducerService.sendEventsInParallelAndWaitForReplies(count);
        return ResponseEntity.ok(String.format("Sent %d events in parallel and received all replies. Total time: %d ms", count, totalTime));
    }
}
