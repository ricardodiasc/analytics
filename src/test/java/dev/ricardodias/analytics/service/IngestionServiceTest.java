package dev.ricardodias.analytics.service;

import dev.ricardodias.analytics.model.UserActionEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class IngestionServiceTest {

    @Mock
    private KafkaTemplate<String, UserActionEvent> kafkaTemplate;

    @Mock
    private DeduplicationService deduplicationService;

    @Mock
    private Acknowledgment acknowledgment;

    private IngestionService ingestionService;

    @BeforeEach
    void setUp() {
        ingestionService = new IngestionService(kafkaTemplate, deduplicationService);
    }

    @Test
    void shouldAckEvenWithEmptyBatch() {
        ingestionService.consumeBatch(Collections.emptyList(), acknowledgment);
        verify(acknowledgment).acknowledge();
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void shouldDiscardOldEvents() {
        UserActionEvent oldEvent = new UserActionEvent("1", "user1", "login", Instant.now().minus(61, ChronoUnit.MINUTES));
        
        ingestionService.consumeBatch(List.of(oldEvent), acknowledgment);
        
        verify(kafkaTemplate, never()).send(any(), any());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldProcessValidEvent() {
        UserActionEvent validEvent = new UserActionEvent("2", "user2", "click", Instant.now());
        when(deduplicationService.isDuplicate(anyString())).thenReturn(false);
        
        ingestionService.consumeBatch(List.of(validEvent), acknowledgment);
        
        verify(kafkaTemplate).send(eq("clean-events"), eq(validEvent));
        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldDiscardDuplicateEvent() {
        UserActionEvent duplicateEvent = new UserActionEvent("3", "user3", "view", Instant.now());
        when(deduplicationService.isDuplicate("3")).thenReturn(true);
        
        ingestionService.consumeBatch(List.of(duplicateEvent), acknowledgment);
        
        verify(kafkaTemplate, never()).send(any(), any());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldProcessEventOnDeduplicationFailure() {
        // FAIL OPEN Scenario
        UserActionEvent event = new UserActionEvent("4", "user4", "error", Instant.now());
        when(deduplicationService.isDuplicate("4")).thenThrow(new RuntimeException("Redis timeout"));
        
        ingestionService.consumeBatch(List.of(event), acknowledgment);
        
        // Should still process
        verify(kafkaTemplate).send(eq("clean-events"), eq(event));
        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldSendToDLTOnValidationFailure() {
        UserActionEvent validEvent = new UserActionEvent("5", "user5", "click", Instant.now());
        UserActionEvent invalidEvent = new UserActionEvent("6", "user6", "INVALID", Instant.now());
        
        when(deduplicationService.isDuplicate(anyString())).thenReturn(false);

        ingestionService.consumeBatch(List.of(validEvent, invalidEvent), acknowledgment);

        // Valid event goes to clean-events
        verify(kafkaTemplate).send(eq("clean-events"), eq(validEvent));
        
        // Invalid event goes to dead-letter-events
        verify(kafkaTemplate).send(eq("dead-letter-events"), eq(invalidEvent));
        
        // Invalid event should NOT go to clean-events
        verify(kafkaTemplate, never()).send(eq("clean-events"), eq(invalidEvent));

        // Batch is acknowledged
        verify(acknowledgment).acknowledge();
    }
}
