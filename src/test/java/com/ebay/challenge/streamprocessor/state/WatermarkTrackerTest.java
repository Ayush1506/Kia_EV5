package com.ebay.challenge.streamprocessor.state;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class WatermarkTrackerTest {

    private WatermarkTracker tracker;
    private static final Instant BASE_TIME = Instant.parse("2024-01-01T12:00:00Z");

    @BeforeEach
    void setUp() {
        tracker = new WatermarkTracker(2); // 2 minutes lateness
    }

    @Test
    void isClickTooLate_withinLateness_returnsFalse() {
        tracker.updateClickWatermark(0, BASE_TIME);
        
        // Event 1 minute behind frontier - within 2 min lateness
        boolean result = tracker.isClickTooLate(0, BASE_TIME.minusSeconds(60));
        
        assertFalse(result);
    }

    @Test
    void isClickTooLate_beyondLateness_returnsTrue() {
        tracker.updateClickWatermark(0, BASE_TIME);
        
        // Event 3 minutes behind frontier - beyond 2 min lateness
        boolean result = tracker.isClickTooLate(0, BASE_TIME.minusSeconds(180));
        
        assertTrue(result);
    }

    @Test
    void isClickTooLate_noFrontierYet_returnsFalse() {
        // No watermark updates yet
        boolean result = tracker.isClickTooLate(0, BASE_TIME.minusSeconds(300));
        
        assertFalse(result);
    }

    @Test
    void isPageViewTooLate_withinLateness_returnsFalse() {
        tracker.updatePageViewWatermark(0, BASE_TIME);
        
        boolean result = tracker.isPageViewTooLate(0, BASE_TIME.minusSeconds(60));
        
        assertFalse(result);
    }

    @Test
    void isPageViewTooLate_beyondLateness_returnsTrue() {
        tracker.updatePageViewWatermark(0, BASE_TIME);
        
        boolean result = tracker.isPageViewTooLate(0, BASE_TIME.minusSeconds(180));
        
        assertTrue(result);
    }

    @Test
    void getGlobalMinWatermark_bothStreamsHaveData_returnsMin() {
        tracker.updateClickWatermark(0, BASE_TIME);
        tracker.updatePageViewWatermark(0, BASE_TIME.plusSeconds(300)); // 5 min later
        
        Instant result = tracker.getGlobalMinWatermark();
        
        assertEquals(BASE_TIME, result);
    }

    @Test
    void getGlobalMinWatermark_noData_returnsMinInstant() {
        Instant result = tracker.getGlobalMinWatermark();
        
        assertEquals(Instant.MIN, result);
    }

    @Test
    void watermarkAdvancesMonotonically() {
        tracker.updateClickWatermark(0, BASE_TIME.plusSeconds(300));
        tracker.updateClickWatermark(0, BASE_TIME); // Earlier time - should not regress
        
        // Event at BASE_TIME should still be late (frontier stayed at +300)
        boolean result = tracker.isClickTooLate(0, BASE_TIME.minusSeconds(60));
        
        assertTrue(result);
    }
}
