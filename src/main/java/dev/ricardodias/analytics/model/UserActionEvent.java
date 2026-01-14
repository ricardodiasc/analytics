package dev.ricardodias.analytics.model;

import java.time.Instant;

public record UserActionEvent(String eventId, String userId, String action, Instant timestamp) {
}
