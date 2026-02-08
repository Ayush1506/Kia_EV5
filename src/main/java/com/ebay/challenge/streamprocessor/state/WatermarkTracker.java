package com.ebay.challenge.streamprocessor.state;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks watermarks per partition to handle out-of-order events.
 *
 * Watermark represents the point in event-time up to which we believe we have seen all events.
 * Events arriving with event_time < watermark - allowedLateness are considered too late.
 */
@Slf4j
@Component
public class WatermarkTracker {
    private final Duration allowedLateness;

    // Tracks the furthest timestamp seen in each stream per partition
    private final ConcurrentHashMap<Integer, Instant> clickFrontier = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, Instant> pvFrontier = new ConcurrentHashMap<>();
    // Tracks the absolute furthest timestamp seen in the partition (either stream)
    private final ConcurrentHashMap<Integer, Instant> partitionFrontier = new ConcurrentHashMap<>();

    public WatermarkTracker(
            @Value("${watermark.allowed-lateness-minutes:2}") int allowedLatenessMinutes) {
        this.allowedLateness = Duration.ofMinutes(allowedLatenessMinutes);
    }

    public void updateClickWatermark(int p, Instant time) {
        clickFrontier.compute(p, (k, v) -> (v == null || time.isAfter(v)) ? time : v);
        updatePartitionFrontier(p, time);
    }

    public void updatePageViewWatermark(int p, Instant time) {
        pvFrontier.compute(p, (k, v) -> (v == null || time.isAfter(v)) ? time : v);
        updatePartitionFrontier(p, time);
    }

    private void updatePartitionFrontier(int p, Instant time) {
        partitionFrontier.compute(p, (k, v) -> (v == null || time.isAfter(v)) ? time : v);
    }

    /**
     * LATENESS CHECK: Compare against the SAME stream's frontier only.
     * A click is late if it's behind the click frontier.
     * A page view is late if it's behind the page view frontier.
     */
    public boolean isClickTooLate(int p, Instant time) {
        Instant frontier = clickFrontier.getOrDefault(p, Instant.MIN);
        return frontier != Instant.MIN && time.isBefore(frontier.minus(allowedLateness));
    }

    public boolean isPageViewTooLate(int p, Instant time) {
        Instant frontier = pvFrontier.getOrDefault(p, Instant.MIN);
        return frontier != Instant.MIN && time.isBefore(frontier.minus(allowedLateness));
    }

    /**
     * FLUSH CHECK: Use the Global Minimum.
     * We only flush when the SLOWEST stream has passed the event time + lateness.
     */
    public Instant getGlobalMinWatermark() {
        // If one stream is empty, we use the other's frontier as the baseline
        Instant minClick = clickFrontier.values().stream().min(Instant::compareTo).orElse(Instant.MAX);
        Instant minPv = pvFrontier.values().stream().min(Instant::compareTo).orElse(Instant.MAX);

        Instant min = minClick.isBefore(minPv) ? minClick : minPv;
        return min == Instant.MAX ? Instant.MIN : min;
    }

    public Duration getAllowedLateness() { return allowedLateness; }
}
