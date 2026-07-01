package com.sporty.livetracker.controller;

import com.sporty.livetracker.model.dto.EventStatus;
import com.sporty.livetracker.model.dto.request.EventStatusRequest;
import com.sporty.livetracker.model.dto.response.EventStatusResponse;
import com.sporty.livetracker.service.EventSchedulerService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@Slf4j
@RestController
@RequestMapping("/events")
@RequiredArgsConstructor
public class EventStatusController {

    private final EventSchedulerService schedulerService;

    @PostMapping("/status")
    public EventStatusResponse updateStatus(@Valid @RequestBody EventStatusRequest request) {
        final String eventId = request.eventId();
        final EventStatus status = request.status();
        log.info("Received status update: eventId={}, status={}", eventId, status);
        schedulerService.updateEventStatus(eventId, status);
        return new EventStatusResponse(eventId, status.getValue(), "Event status updated successfully");
    }
}
