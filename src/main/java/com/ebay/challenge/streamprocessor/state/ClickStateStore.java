package com.ebay.challenge.streamprocessor.state;

import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListSet;

import static java.util.Comparator.comparing;

/**
 * Stores ad click events partitioned by user_id for efficient windowed joins.
 *
 * Thread-safe implementation with per-user locking for fine-grained concurrency.
 * Implements state eviction to prevent unbounded memory growth.
 *
 */
@Slf4j
@Component
public class ClickStateStore {

    // Attribution window: clicks within last 30 minutes can be attributed
    private static final Duration ATTRIBUTION_WINDOW = Duration.ofMinutes(30);

    private final ConcurrentHashMap<String, ConcurrentSkipListSet<AdClickEvent>> userClicks = new ConcurrentHashMap<>();

    /**
     * Add a click event to the state store.
     *
     * - Use locks for thread safety
     * - Store clicks sorted by event time (most recent first)
     * - Handle concurrent access properly
     *
     * @param click the ad click event
     */
    public void addClick(AdClickEvent click) {
        log.debug("Adding click {} for user {}", click.getClickId(), click.getUserId());
        userClicks.computeIfAbsent(click.getUserId(), k -> 
            new ConcurrentSkipListSet<>(
                comparing(AdClickEvent::getEventTime).reversed()
            )
        ).add(click);
    }

    /**
     * Find the most recent click for a user within the attribution window.
     *
     * - Search for clicks in window: [pageViewTime - 30 minutes, pageViewTime]
     * - Return the most recent click within the window
     * - Return null if no click found
     *
     * @param userId the user ID
     * @param pageViewTime the page view event time
     * @return the most recent click within 30 minutes before the page view, or null if none found
     */
    public AdClickEvent findAttributableClick(String userId, Instant pageViewTime) {
        log.debug("Finding attributable click for user {} at time {}", userId, pageViewTime);
        
        ConcurrentSkipListSet<AdClickEvent> clicks = userClicks.get(userId);
        if (clicks == null) {
            return null;
        }
        
        Instant windowStart = pageViewTime.minus(ATTRIBUTION_WINDOW);
        
        for (AdClickEvent click : clicks) {
            if (click.getEventTime().isAfter(pageViewTime)) {
                continue;
            }
            if (click.getEventTime().isBefore(windowStart)) {
                break;
            }
            return click;
        }
        
        return null;
    }

    /**
     * Evict old clicks that are beyond the retention window.
     * Prevents unbounded memory growth.
     *
     * - Remove clicks older than the cutoff time
     * - Clean up empty user entries
     * - Return count of evicted clicks
     *
     * @param cutoffTime clicks older than this time should be evicted
     * @return number of clicks evicted
     */
    public int evictOldClicks(Instant cutoffTime) {
        log.debug("Evicting clicks older than {}", cutoffTime);
        int evictedCount = 0;
        
        for (var entry : userClicks.entrySet()) {
            var clicks = entry.getValue();
            int sizeBefore = clicks.size();
            clicks.removeIf(click -> click.getEventTime().isBefore(cutoffTime));
            evictedCount += sizeBefore - clicks.size();
            
            if (clicks.isEmpty()) {
                userClicks.remove(entry.getKey());
            }
        }
        
        return evictedCount;
    }

    /**
     * Get the total number of clicks currently in state.
     *
     * @return total click count across all users
     */
    public long getTotalClickCount() {
        return userClicks.values().stream().mapToLong(ConcurrentSkipListSet::size).sum();
    }
}
