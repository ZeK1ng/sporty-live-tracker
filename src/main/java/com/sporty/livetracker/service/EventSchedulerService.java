package com.sporty.livetracker.service;

import com.sporty.livetracker.client.ScoreApiClient;
import com.sporty.livetracker.model.dto.EventStatus;
import com.sporty.livetracker.publisher.ScoreEventPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class EventSchedulerService {

    private final ScheduledExecutorService scheduler;
    private final ScoreApiClient scoreApiClient;
    private final ScoreEventPublisher publisher;

    // eventId → scheduled polling task handle
    private final ConcurrentHashMap<String, ScheduledFuture<?>> liveEvents = new ConcurrentHashMap<>();

    public void updateEventStatus(String eventId, EventStatus status) {
        if (status == EventStatus.LIVE) {
            startPolling(eventId);
        } else {
            stopPolling(eventId);
        }
    }

    private void startPolling(String eventId) {
        // computeIfAbsent is atomic: guarantees exactly one task per eventId
        liveEvents.computeIfAbsent(eventId, id -> {
            log.info("Starting polling for eventId={}", id);
            ScorePollingTask task = new ScorePollingTask(id, scoreApiClient, publisher);
            //scheduleWithFixedDelay is used instead of scheduleAtFixedRate to ensure that if a polling task takes longer than 10 seconds,
            // the next execution will wait until the current one finishes, preventing overlapping executions.
            return scheduler.scheduleWithFixedDelay(task, 0, 10, TimeUnit.SECONDS);
        });
    }

    private void stopPolling(String eventId) {
        ScheduledFuture<?> future = liveEvents.remove(eventId);
        if (future != null) {
            future.cancel(false); // don't interrupt an in-progress execution
            log.info("Stopped polling for eventId={}", eventId);
        } else {
            log.debug("Stop requested for eventId={} but no active task found", eventId);
        }
    }

    public Set<String> getLiveEventIds() {
        return Collections.unmodifiableSet(liveEvents.keySet());
    }
}
