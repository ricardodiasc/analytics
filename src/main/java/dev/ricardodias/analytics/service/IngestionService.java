package dev.ricardodias.analytics.service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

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
            kafkaTemplate.send("clean-events", event);
        }

        // 4. Manual Acknowledgment
        acknowledgment.acknowledge();
    }
}
