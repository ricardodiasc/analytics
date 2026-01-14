package dev.ricardodias.analytics.service;

import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class DeduplicationService {

    private final Map<String, Instant> cache = new ConcurrentHashMap<>();

    /**
     * Checks if the event has been seen in the last 10 minutes.
     * Updates the cache if it's a new event.
     *
     * @param eventId The event ID to check.
     * @return true if it is a duplicate, false otherwise.
     */
    public boolean isDuplicate(String eventId) {
        Instant now = Instant.now();
        Instant tenMinutesAgo = now.minus(10, ChronoUnit.MINUTES);
        Instant lastSeen = cache.get(eventId);

        if (lastSeen != null && lastSeen.isAfter(tenMinutesAgo)) {
            return true;
        }

        cache.put(eventId, now);
        return false;
    }
}
