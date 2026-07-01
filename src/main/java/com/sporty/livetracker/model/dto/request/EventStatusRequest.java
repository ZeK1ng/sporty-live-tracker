package com.sporty.livetracker.model.dto.request;

import com.sporty.livetracker.model.dto.EventStatus;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record EventStatusRequest(
        @NotBlank(message = "eventId must not be blank")
        String eventId,

        @NotNull(message = "status must not be null")
        EventStatus status
) {}
