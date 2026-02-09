package com.ebay.challenge.streamprocessor.engine;

import com.ebay.challenge.streamprocessor.model.AdClickEvent;
import com.ebay.challenge.streamprocessor.model.AttributedPageView;
import com.ebay.challenge.streamprocessor.model.PageViewEvent;
import com.ebay.challenge.streamprocessor.output.OutputSink;
import com.ebay.challenge.streamprocessor.state.ClickStateStore;
import com.ebay.challenge.streamprocessor.state.WatermarkTracker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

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
public class JoinEngine {

    private final ClickStateStore clickStore;
    private final WatermarkTracker watermarkTracker;
    private final OutputSink outputSink;

    // Metrics
    private final Counter clicksProcessed;
    private final Counter clicksDroppedLate;
    private final Counter pageViewsProcessed;
    private final Counter pageViewsDroppedLate;
    private final Counter attributionsWithClick;
    private final Counter attributionsWithoutClick;
    private final Timer flushTimer;

    // Buffer to hold page views until they can be safely attributed
    private final ConcurrentHashMap<String, List<PendingPageView>> pendingBuffer = new ConcurrentHashMap<>();

    // Wrapper to hold page view with its acknowledgment for deferred commit
    private record PendingPageView(PageViewEvent event, Acknowledgment ack) {}

    // Track when watermark last changed (for idle detection)
    private volatile Instant lastWatermark = Instant.MIN;
    private final AtomicLong lastWatermarkChangeTime = new AtomicLong(System.currentTimeMillis());

    public JoinEngine(ClickStateStore clickStore, WatermarkTracker watermarkTracker, 
                      OutputSink outputSink, MeterRegistry meterRegistry) {
        this.clickStore = clickStore;
        this.watermarkTracker = watermarkTracker;
        this.outputSink = outputSink;

        // Register metrics
        this.clicksProcessed = meterRegistry.counter("stream.clicks.processed");
        this.clicksDroppedLate = meterRegistry.counter("stream.clicks.dropped.late");
        this.pageViewsProcessed = meterRegistry.counter("stream.pageviews.processed");
        this.pageViewsDroppedLate = meterRegistry.counter("stream.pageviews.dropped.late");
        this.attributionsWithClick = meterRegistry.counter("stream.attributions.with_click");
        this.attributionsWithoutClick = meterRegistry.counter("stream.attributions.without_click");
        this.flushTimer = meterRegistry.timer("stream.flush.duration");

        // Gauges for state size
        meterRegistry.gauge("stream.state.pending_buffer.size", pendingBuffer, ConcurrentHashMap::size);
        meterRegistry.gauge("stream.state.click_store.size", clickStore, ClickStateStore::getTotalClickCount);
    }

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
        if (watermarkTracker.isClickTooLate(click.getPartition(), click.getEventTime())) {
            log.warn("Dropping late click: {} (EventTime: {})",
                    click.getClickId(), click.getEventTime());
            clicksDroppedLate.increment();
            return;
        }

        clickStore.addClick(click);
        watermarkTracker.updateClickWatermark(click.getPartition(), click.getEventTime());
        clicksProcessed.increment();
    }

    /**
     * Process a page view event.
     * Buffers the event instead of emitting immediately.
     * Offset commit is deferred until the page view is flushed.
     *
     * @param pageView the page view event
     * @param ack the Kafka acknowledgment for deferred commit
     */
    public void processPageView(PageViewEvent pageView, Acknowledgment ack) {
        if (watermarkTracker.isPageViewTooLate(pageView.getPartition(), pageView.getEventTime())) {
            log.warn("Dropping late page view: {}", pageView.getEventId());
            pageViewsDroppedLate.increment();
            if (ack != null) ack.acknowledge();
            return;
        }

        // Buffer the page view with its acknowledgment
        pendingBuffer.computeIfAbsent(pageView.getUserId(), k -> new CopyOnWriteArrayList<>())
                .add(new PendingPageView(pageView, ack));

        watermarkTracker.updatePageViewWatermark(pageView.getPartition(), pageView.getEventTime());
        pageViewsProcessed.increment();
    }

    /**
     * Periodically flushes the buffer based on Watermark (Event Time)
     * or System Clock (Idling Protection).
     */
    @Scheduled(fixedRate = 2000)
    public void maintenanceTask() {
        flushPendingViews();
        evictOldClicks();
    }

    private void flushPendingViews() {
        flushTimer.record(() -> {
            Instant globalWatermark = watermarkTracker.getGlobalMinWatermark();
            Duration allowedLateness = watermarkTracker.getAllowedLateness();
            
            // Track if watermark has advanced
            if (!globalWatermark.equals(lastWatermark)) {
                lastWatermark = globalWatermark;
                lastWatermarkChangeTime.set(System.currentTimeMillis());
            }
            
            // Idle timeout: if no watermark progress for configured idle period, flush all pending
            long idleMs = System.currentTimeMillis() - lastWatermarkChangeTime.get();
            long idleTimeoutMs = allowedLateness.toMillis();
            boolean streamIdle = idleMs > idleTimeoutMs;
            
            log.debug("flushPendingViews: watermark={}, idle={}ms, streamIdle={}", globalWatermark, idleMs, streamIdle);

            pendingBuffer.forEach((userId, views) -> {
                views.removeIf(pending -> {
                    PageViewEvent event = pending.event();
                    boolean watermarkPassed = (globalWatermark != Instant.MIN) &&
                            globalWatermark.isAfter(event.getEventTime().plus(allowedLateness));

                    if (watermarkPassed || streamIdle) {
                        emitAttributedView(event);
                        if (pending.ack() != null) {
                            pending.ack().acknowledge();
                        }
                        return true;
                    }
                    return false;
                });

                if (views.isEmpty()) {
                    pendingBuffer.remove(userId);
                }
            });
        });
    }

    private void emitAttributedView(PageViewEvent view) {
        AdClickEvent click = clickStore.findAttributableClick(view.getUserId(), view.getEventTime());

        AttributedPageView attributed = AttributedPageView.builder()
                .pageViewId(view.getEventId())
                .userId(view.getUserId())
                .eventTime(view.getEventTime())
                .url(view.getUrl())
                .attributedCampaignId(click != null ? click.getCampaignId() : null)
                .attributedClickId(click != null ? click.getClickId() : null)
                .build();

        log.info("SAVING: AttributedPageView{{pageViewId='{}', userId='{}', campaignId='{}', clickId='{}'}}",
                attributed.getPageViewId(), attributed.getUserId(), 
                attributed.getAttributedCampaignId(), attributed.getAttributedClickId());
        outputSink.write(attributed);

        if (click != null) {
            attributionsWithClick.increment();
        } else {
            attributionsWithoutClick.increment();
        }
    }

    private void evictOldClicks() {
        Instant minWatermark = watermarkTracker.getGlobalMinWatermark();
        if (minWatermark == Instant.MIN) return;

        // Clicks older than 30 mins (window) + lateness are no longer useful
        Instant cutoff = minWatermark.minus(Duration.ofMinutes(30)).minus(watermarkTracker.getAllowedLateness());
        clickStore.evictOldClicks(cutoff);
    }
}