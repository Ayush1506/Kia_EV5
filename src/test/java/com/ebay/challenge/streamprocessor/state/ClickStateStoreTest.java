package com.ebay.challenge.streamprocessor.state;

import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class ClickStateStoreTest {

    private ClickStateStore store;
    private static final Instant BASE_TIME = Instant.parse("2024-01-01T12:00:00Z");

    @BeforeEach
    void setUp() {
        store = new ClickStateStore();
    }

    @Test
    void findAttributableClick_normalCase_returnsClick() {
        // Click at 12:00, page view at 12:10
        AdClickEvent click = AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME)
                .campaignId("campaign_A")
                .clickId("click_1")
                .build();
        store.addClick(click);

        Instant pageViewTime = BASE_TIME.plusSeconds(600); // 12:10
        AdClickEvent result = store.findAttributableClick("user_1", pageViewTime);

        assertNotNull(result);
        assertEquals("click_1", result.getClickId());
        assertEquals("campaign_A", result.getCampaignId());
    }

    @Test
    void findAttributableClick_multipleClicks_returnsLatest() {
        // Two clicks: 12:00 and 12:05, page view at 12:10
        store.addClick(AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME)
                .campaignId("campaign_A")
                .clickId("click_1")
                .build());

        store.addClick(AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME.plusSeconds(300)) // 12:05
                .campaignId("campaign_B")
                .clickId("click_2")
                .build());

        Instant pageViewTime = BASE_TIME.plusSeconds(600); // 12:10
        AdClickEvent result = store.findAttributableClick("user_1", pageViewTime);

        assertNotNull(result);
        assertEquals("click_2", result.getClickId());
        assertEquals("campaign_B", result.getCampaignId());
    }

    @Test
    void findAttributableClick_clickOutsideWindow_returnsNull() {
        // Click at 12:00, page view at 12:35 (35 min later, outside 30 min window)
        store.addClick(AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME)
                .campaignId("campaign_A")
                .clickId("click_1")
                .build());

        Instant pageViewTime = BASE_TIME.plusSeconds(2100); // 12:35
        AdClickEvent result = store.findAttributableClick("user_1", pageViewTime);

        assertNull(result);
    }

    @Test
    void findAttributableClick_noClickForUser_returnsNull() {
        store.addClick(AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME)
                .campaignId("campaign_A")
                .clickId("click_1")
                .build());

        AdClickEvent result = store.findAttributableClick("user_2", BASE_TIME.plusSeconds(600));

        assertNull(result);
    }

    @Test
    void findAttributableClick_clickAfterPageView_returnsNull() {
        // Click at 12:10, page view at 12:00 (click is after page view)
        store.addClick(AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME.plusSeconds(600)) // 12:10
                .campaignId("campaign_A")
                .clickId("click_1")
                .build());

        AdClickEvent result = store.findAttributableClick("user_1", BASE_TIME); // 12:00

        assertNull(result);
    }

    @Test
    void evictOldClicks_removesOldClicks() {
        store.addClick(AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME)
                .campaignId("campaign_A")
                .clickId("click_1")
                .build());

        store.addClick(AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME.plusSeconds(3600)) // 1 hour later
                .campaignId("campaign_B")
                .clickId("click_2")
                .build());

        // Evict clicks older than 12:30
        int evicted = store.evictOldClicks(BASE_TIME.plusSeconds(1800));

        assertEquals(1, evicted);
        assertEquals(1, store.getTotalClickCount());
    }
}
