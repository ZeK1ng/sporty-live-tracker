package com.sporty.livetracker.service;

import com.sporty.livetracker.client.ScoreApiClient;
import com.sporty.livetracker.model.dto.response.ScoreApiResponse;
import com.sporty.livetracker.model.message.ScoreMessage;
import com.sporty.livetracker.publisher.ScoreEventPublisher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;

import java.time.Instant;

@Slf4j
@RequiredArgsConstructor
public class ScorePollingTask implements Runnable {

    private final String eventId;
    private final ScoreApiClient scoreApiClient;
    private final ScoreEventPublisher publisher;

    @Override
    public void run() {
        MDC.put("eventId", eventId);
        try {
            log.debug("Polling score for event {}", eventId);
            ScoreApiResponse response = scoreApiClient.fetchScore(eventId);
            ScoreMessage message = new ScoreMessage(response.eventId(), response.currentScore(), Instant.now());
            publisher.publish(message);
        } catch (Exception e) {
            // Must catch all exceptions: ScheduledExecutorService silently stops rescheduling
            // if run() throws, which would silently kill the polling cycle.
            log.error("Polling cycle failed for eventId={}: {}", eventId, e.getMessage());
        } finally {
            MDC.clear();
        }
    }
}
