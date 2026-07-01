package com.sporty.livetracker.service;

import com.sporty.livetracker.client.ScoreApiClient;
import com.sporty.livetracker.model.dto.EventStatus;
import com.sporty.livetracker.model.dto.response.ScoreApiResponse;
import com.sporty.livetracker.publisher.ScoreEventPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class EventSchedulerServiceTest {

    @Mock
    private ScheduledExecutorService scheduler;

    @Mock
    private ScoreApiClient scoreApiClient;

    @Mock
    private ScoreEventPublisher publisher;

    @Mock
    private ScheduledFuture<?> scheduledFuture;

    private EventSchedulerService service;

    @BeforeEach
    void setUp() {
        service = new EventSchedulerService(scheduler, scoreApiClient, publisher);
        // doReturn avoids the unchecked cast warning that when(...) triggers
        // due to ScheduledFuture<?>'s wildcard. lenient() lets tests that
        // never invoke the scheduler (e.g. unknown-event no-op) opt out.
        lenient().doReturn(scheduledFuture)
                .when(scheduler).scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any());
    }

    @Test
    void markLive_schedulesTaskWithFixedDelay() {
        service.updateEventStatus("event-1", EventStatus.LIVE);

        verify(scheduler).scheduleWithFixedDelay(any(Runnable.class), eq(0L), eq(10L), eq(java.util.concurrent.TimeUnit.SECONDS));
        assertThat(service.getLiveEventIds()).contains("event-1");
    }

    @Test
    void markLiveTwice_schedulesOnlyOneTask() {
        service.updateEventStatus("event-1", EventStatus.LIVE);
        service.updateEventStatus("event-1", EventStatus.LIVE);

        verify(scheduler, times(1)).scheduleWithFixedDelay(any(), anyLong(), anyLong(), any());
    }

    @Test
    void markNotLive_cancelsTask() {
        service.updateEventStatus("event-1", EventStatus.LIVE);
        service.updateEventStatus("event-1", EventStatus.NOT_LIVE);

        verify(scheduledFuture).cancel(false);
        assertThat(service.getLiveEventIds()).doesNotContain("event-1");
    }

    @Test
    void markNotLive_nonExistentEvent_doesNotThrow() {
        service.updateEventStatus("unknown-event", EventStatus.NOT_LIVE);
        verifyNoInteractions(scheduler);
    }

    @Test
    void multipleEvents_scheduledIndependently() {
        service.updateEventStatus("event-1", EventStatus.LIVE);
        service.updateEventStatus("event-2", EventStatus.LIVE);
        service.updateEventStatus("event-3", EventStatus.LIVE);

        assertThat(service.getLiveEventIds()).containsExactlyInAnyOrder("event-1", "event-2", "event-3");
        verify(scheduler, times(3)).scheduleWithFixedDelay(any(), anyLong(), anyLong(), any());
    }

    @Test
    void markNotLive_onlyRemovesTargetEvent() {
        service.updateEventStatus("event-1", EventStatus.LIVE);
        service.updateEventStatus("event-2", EventStatus.LIVE);
        service.updateEventStatus("event-1", EventStatus.NOT_LIVE);

        assertThat(service.getLiveEventIds()).containsExactly("event-2");
    }

    @Test
    void pollingTaskTargetsTheCorrectEventId() {
        ArgumentCaptor<Runnable> runnableCaptor = ArgumentCaptor.forClass(Runnable.class);
        when(scoreApiClient.fetchScore("event-42"))
                .thenReturn(new ScoreApiResponse("event-42", "1:0"));

        service.updateEventStatus("event-42", EventStatus.LIVE);
        verify(scheduler).scheduleWithFixedDelay(runnableCaptor.capture(), anyLong(), anyLong(), any());

        // Running the task should reach the API with the same eventId — proves
        // the task was constructed with the right id, not just the right type.
        runnableCaptor.getValue().run();
        verify(scoreApiClient).fetchScore("event-42");
    }

    @Test
    void cycleLiveNotLiveLive_createsFreshTask() {
        service.updateEventStatus("event-1", EventStatus.LIVE);
        service.updateEventStatus("event-1", EventStatus.NOT_LIVE);
        service.updateEventStatus("event-1", EventStatus.LIVE);

        verify(scheduler, times(2))
                .scheduleWithFixedDelay(any(), anyLong(), anyLong(), any());
        verify(scheduledFuture).cancel(false);
        assertThat(service.getLiveEventIds()).contains("event-1");
    }

    @Test
    void getLiveEventIds_isUnmodifiable() {
        service.updateEventStatus("event-1", EventStatus.LIVE);

        assertThatThrownBy(() -> service.getLiveEventIds().add("hack"))
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
