package com.ebay.challenge.streamprocessor.engine;

import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import com.ebay.challenge.streamprocessor.model.AttributedPageView;
import com.ebay.challenge.streamprocessor.model.PageViewEvent;
import com.ebay.challenge.streamprocessor.output.OutputSink;
import com.ebay.challenge.streamprocessor.state.ClickStateStore;
import com.ebay.challenge.streamprocessor.state.WatermarkTracker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Core join engine that performs windowed attribution joins between page views and ad clicks.
 *
 * Join semantics:
 * - For each page_view, find the most recent ad_click for the same user
 *   within 30 minutes before the page view (in event time)
 * - Handle out-of-order arrivals through watermark tracking
 *
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class JoinEngine {

    private final ClickStateStore clickStore;
    private final WatermarkTracker watermarkTracker;
    private final OutputSink outputSink;

    /**
     * Process an ad click event.
     * Store the click in state for future attribution.
     *
     * - Check if event is too late using watermarkTracker
     * - Store the click in clickStore
     * - Update watermark for the partition
     *
     * @param click the ad click event
     */
    public void processClick(AdClickEvent click) {
        log.debug("Processing click: {}", click.getClickId());

        if (watermarkTracker.isTooLate(click.getPartition(), click.getEventTime())) {
            log.warn("Dropping late click {} from partition {} (event_time: {})",
                click.getClickId(), click.getPartition(), click.getEventTime());
            return;
        }

        clickStore.addClick(click);
        watermarkTracker.updateWatermark(click.getPartition(), click.getEventTime());
    }

    /**
     * Process a page view event.
     * Find matching click and emit attributed page view.
     *
     * - Check if event is too late using watermarkTracker
     * - Find attributable click from clickStore
     * - Create and emit AttributedPageView
     * - Update watermark for the partition
     *
     * @param pageView the page view event
     */
    public void processPageView(PageViewEvent pageView) {
        log.debug("Processing page view: {}", pageView.getEventId());

        if (watermarkTracker.isTooLate(pageView.getPartition(), pageView.getEventTime())) {
            log.warn("Dropping late page view {} from partition {} (event_time: {})",
                pageView.getEventId(), pageView.getPartition(), pageView.getEventTime());
            return;
        }

        AdClickEvent attributableClick = clickStore.findAttributableClick(pageView.getUserId(), pageView.getEventTime());

        AttributedPageView attributed = AttributedPageView.builder()
            .pageViewId(pageView.getEventId())
            .userId(pageView.getUserId())
            .eventTime(pageView.getEventTime())
            .url(pageView.getUrl())
            .attributedCampaignId(attributableClick != null ? attributableClick.getCampaignId() : null)
            .attributedClickId(attributableClick != null ? attributableClick.getClickId() : null)
            .build();

        outputSink.write(attributed);
        watermarkTracker.updateWatermark(pageView.getPartition(), pageView.getEventTime());
    }

    /**
     * Scheduled task to evict old clicks from state.
     * Runs every 30 seconds to prevent unbounded memory growth.
     *
     * - Evict clicks older than the watermark cutoff
     * - Use clickStore.evictOldClicks() with appropriate cutoff time
     */
    @Scheduled(fixedRate = 30000)
    public void evictOldClicks() {
        log.debug("Running state eviction");
        Instant minWatermark = watermarkTracker.getMinWatermark();
        if (minWatermark == Instant.MIN) {
            return;
        }
        Instant cutoff = minWatermark
            .minus(Duration.ofMinutes(30))
            .minus(watermarkTracker.getAllowedLateness());
        int evicted = clickStore.evictOldClicks(cutoff);
        if (evicted > 0) {
            log.info("Evicted {} old clicks (cutoff: {})", evicted, cutoff);
        }
    }
}
