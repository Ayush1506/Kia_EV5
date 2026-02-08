package com.ebay.challenge.streamprocessor.engine;

import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import com.ebay.challenge.streamprocessor.model.AttributedPageView;
import com.ebay.challenge.streamprocessor.model.PageViewEvent;
import com.ebay.challenge.streamprocessor.output.OutputSink;
import com.ebay.challenge.streamprocessor.state.ClickStateStore;
import com.ebay.challenge.streamprocessor.state.WatermarkTracker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class JoinEngineTest {

    private JoinEngine joinEngine;
    private ClickStateStore clickStore;
    private WatermarkTracker watermarkTracker;
    private OutputSink outputSink;

    private static final Instant BASE_TIME = Instant.parse("2024-01-01T12:00:00Z");

    @BeforeEach
    void setUp() {
        clickStore = new ClickStateStore();
        watermarkTracker = new WatermarkTracker(2); // 2 min lateness
        outputSink = mock(OutputSink.class);
        joinEngine = new JoinEngine(clickStore, watermarkTracker, outputSink);
    }

    @Test
    void normalAttribution_clickBeforePageView() {
        // Click at 12:05
        AdClickEvent click = AdClickEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME.plusSeconds(300))
                .campaignId("campaign_A")
                .clickId("click_1")
                .partition(0)
                .build();
        joinEngine.processClick(click);

        // Page view at 12:10
        PageViewEvent pageView = PageViewEvent.builder()
                .userId("user_1")
                .eventTime(BASE_TIME.plusSeconds(600))
                .url("https://example.com")
                .eventId("pv_1")
                .partition(0)
                .build();
        joinEngine.processPageView(pageView, null);

        // Advance watermark to trigger flush
        advanceWatermarkAndFlush(BASE_TIME.plusSeconds(900)); // 12:15

        ArgumentCaptor<AttributedPageView> captor = ArgumentCaptor.forClass(AttributedPageView.class);
        verify(outputSink).write(captor.capture());

        AttributedPageView result = captor.getValue();
        assertEquals("pv_1", result.getPageViewId());
        assertEquals("campaign_A", result.getAttributedCampaignId());
        assertEquals("click_1", result.getAttributedClickId());
    }

    @Test
    void outOfOrderEvents_clickArrivesAfterPageView() {
        // Page view at 12:15 arrives first
        PageViewEvent pageView = PageViewEvent.builder()
                .userId("user_2")
                .eventTime(BASE_TIME.plusSeconds(900))
                .url("https://example.com")
                .eventId("pv_2")
                .partition(0)
                .build();
        joinEngine.processPageView(pageView, null);

        // Click at 12:12 arrives later (out of order but within lateness)
        AdClickEvent click = AdClickEvent.builder()
                .userId("user_2")
                .eventTime(BASE_TIME.plusSeconds(720))
                .campaignId("campaign_B")
                .clickId("click_2")
                .partition(0)
                .build();
        joinEngine.processClick(click);

        // Advance watermark to trigger flush
        advanceWatermarkAndFlush(BASE_TIME.plusSeconds(1200)); // 12:20

        ArgumentCaptor<AttributedPageView> captor = ArgumentCaptor.forClass(AttributedPageView.class);
        verify(outputSink).write(captor.capture());

        AttributedPageView result = captor.getValue();
        assertEquals("pv_2", result.getPageViewId());
        assertEquals("campaign_B", result.getAttributedCampaignId());
    }

    @Test
    void multipleClicks_attributesToMostRecent() {
        // Click 1 at 12:20
        joinEngine.processClick(AdClickEvent.builder()
                .userId("user_3")
                .eventTime(BASE_TIME.plusSeconds(1200))
                .campaignId("campaign_C")
                .clickId("click_3a")
                .partition(0)
                .build());

        // Click 2 at 12:25 (more recent)
        joinEngine.processClick(AdClickEvent.builder()
                .userId("user_3")
                .eventTime(BASE_TIME.plusSeconds(1500))
                .campaignId("campaign_D")
                .clickId("click_3b")
                .partition(0)
                .build());

        // Page view at 12:30
        joinEngine.processPageView(PageViewEvent.builder()
                .userId("user_3")
                .eventTime(BASE_TIME.plusSeconds(1800))
                .url("https://example.com")
                .eventId("pv_3")
                .partition(0)
                .build(), null);

        advanceWatermarkAndFlush(BASE_TIME.plusSeconds(2100)); // 12:35

        ArgumentCaptor<AttributedPageView> captor = ArgumentCaptor.forClass(AttributedPageView.class);
        verify(outputSink).write(captor.capture());

        AttributedPageView result = captor.getValue();
        assertEquals("campaign_D", result.getAttributedCampaignId());
        assertEquals("click_3b", result.getAttributedClickId());
    }

    @Test
    void clickOutsideWindow_noAttribution() {
        // Click at 12:35
        joinEngine.processClick(AdClickEvent.builder()
                .userId("user_4")
                .eventTime(BASE_TIME.plusSeconds(2100))
                .campaignId("campaign_E")
                .clickId("click_4")
                .partition(0)
                .build());

        // Page view at 13:10 (35 min later, outside 30 min window)
        joinEngine.processPageView(PageViewEvent.builder()
                .userId("user_4")
                .eventTime(BASE_TIME.plusSeconds(4200))
                .url("https://example.com")
                .eventId("pv_4")
                .partition(0)
                .build(), null);

        advanceWatermarkAndFlush(BASE_TIME.plusSeconds(4500)); // 13:15

        ArgumentCaptor<AttributedPageView> captor = ArgumentCaptor.forClass(AttributedPageView.class);
        verify(outputSink).write(captor.capture());

        AttributedPageView result = captor.getValue();
        assertNull(result.getAttributedCampaignId());
        assertNull(result.getAttributedClickId());
    }

    @Test
    void noClickForUser_nullAttribution() {
        // Page view with no prior click
        joinEngine.processPageView(PageViewEvent.builder()
                .userId("user_6")
                .eventTime(BASE_TIME.plusSeconds(4800))
                .url("https://example.com")
                .eventId("pv_6")
                .partition(0)
                .build(), null);

        advanceWatermarkAndFlush(BASE_TIME.plusSeconds(5100));

        ArgumentCaptor<AttributedPageView> captor = ArgumentCaptor.forClass(AttributedPageView.class);
        verify(outputSink).write(captor.capture());

        AttributedPageView result = captor.getValue();
        assertEquals("pv_6", result.getPageViewId());
        assertNull(result.getAttributedCampaignId());
        assertNull(result.getAttributedClickId());
    }

    @Test
    void lateClick_isDropped() {
        // First, advance the click frontier
        joinEngine.processClick(AdClickEvent.builder()
                .userId("other_user")
                .eventTime(BASE_TIME.plusSeconds(600)) // 12:10
                .campaignId("campaign_X")
                .clickId("click_x")
                .partition(0)
                .build());

        // Now try to process a late click (12:00, which is 10 min behind 12:10 frontier)
        // With 2 min lateness, this should be dropped
        joinEngine.processClick(AdClickEvent.builder()
                .userId("user_late")
                .eventTime(BASE_TIME) // 12:00
                .campaignId("campaign_LATE")
                .clickId("click_late")
                .partition(0)
                .build());

        // Verify the late click was not stored
        assertNull(clickStore.findAttributableClick("user_late", BASE_TIME.plusSeconds(300)));
    }

    private void advanceWatermarkAndFlush(Instant time) {
        // Advance both streams to trigger flush
        watermarkTracker.updateClickWatermark(0, time);
        watermarkTracker.updatePageViewWatermark(0, time);
        joinEngine.maintenanceTask();
    }
}
