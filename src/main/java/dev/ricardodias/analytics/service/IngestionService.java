package dev.ricardodias.analytics.service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import dev.ricardodias.analytics.model.UserActionEvent;

@Service
public class IngestionService {

    private final KafkaTemplate<String, UserActionEvent> kafkaTemplate;
    private final DeduplicationService deduplicationService;

    public IngestionService(KafkaTemplate<String, UserActionEvent> kafkaTemplate, DeduplicationService deduplicationService) {
        this.kafkaTemplate = kafkaTemplate;
        this.deduplicationService = deduplicationService;
    }

    @KafkaListener(topics = "raw-events")
    public void consumeBatch(List<UserActionEvent> events, Acknowledgment acknowledgment) {
        Instant now = Instant.now();
        Instant oneHourAgo = now.minus(1, ChronoUnit.HOURS);

        for (UserActionEvent event : events) {
            if (event == null) continue;

            // 1. Filter: Discard events older than 1 hour
            if (event.timestamp().isBefore(oneHourAgo)) {
                continue; // Discard
            }

            // 2. Deduplicate: Check if eventId was seen in the last 10 minutes
            // Strategy: FAIL OPEN. If Redis/Cache fails, we process the event to avoid data loss.
            boolean isDuplicate;
            try {
                isDuplicate = deduplicationService.isDuplicate(event.eventId());
            } catch (Exception e) {
                // Log the error (simulated)
                System.err.println("Deduplication check failed for event " + event.eventId() + ": " + e.getMessage());
                isDuplicate = false; // Assume not duplicate to ensure processing
            }

            if (isDuplicate) {
                continue; // Duplicate, discard
            }

            // 3. Produce: Valid events go to clean-events topic
            try {
                // Simulate potential validation logic here that could fail
                validateEvent(event);
                kafkaTemplate.send("clean-events", event);
            } catch (Exception e) {
                System.err.println("Failed to process event " + event.eventId() + ": " + e.getMessage());
                // Send to Dead Letter Topic (DLT)
                kafkaTemplate.send("dead-letter-events", event);
            }
        }

        // 4. Manual Acknowledgment
        acknowledgment.acknowledge();
    }

    private void validateEvent(UserActionEvent event) {
        // Placeholder for complex validation logic
        if ("INVALID".equals(event.action())) {
            throw new IllegalArgumentException("Invalid action type");
        }
    }
}
