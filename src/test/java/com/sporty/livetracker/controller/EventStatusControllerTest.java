package com.sporty.livetracker.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sporty.livetracker.model.dto.EventStatus;
import com.sporty.livetracker.model.dto.request.EventStatusRequest;
import com.sporty.livetracker.service.EventSchedulerService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(EventStatusController.class)
class EventStatusControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private EventSchedulerService schedulerService;

    @ParameterizedTest
    @EnumSource(EventStatus.class)
    void updateStatus_validStatus_returns200(EventStatus status) throws Exception {
        EventStatusRequest request = new EventStatusRequest("event-42", status);

        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.eventId").value("event-42"))
                .andExpect(jsonPath("$.status").value(status.getValue()));

        verify(schedulerService).updateEventStatus("event-42", status);
    }

    @Test
    void updateStatus_missingEventId_returns400() throws Exception {
        String body = "{\"status\": \"live\"}";

        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Validation failed"))
                .andExpect(jsonPath("$.details.eventId").exists());

        verifyNoInteractions(schedulerService);
    }

    @Test
    void updateStatus_missingStatus_returns400() throws Exception {
        String body = "{\"eventId\": \"event-42\"}";

        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Validation failed"))
                .andExpect(jsonPath("$.details.status").exists());

        verifyNoInteractions(schedulerService);
    }

    @Test
    void updateStatus_invalidStatusValue_returns400WithFriendlyMessage() throws Exception {
        String body = "{\"eventId\": \"event-42\", \"status\": \"invalid\"}";

        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error")
                        .value("Invalid status value. Accepted values: 'live', 'not live'"));

        verifyNoInteractions(schedulerService);
    }

    @Test
    void updateStatus_malformedJson_returns400() throws Exception {
        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{not json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Invalid request body"));

        verifyNoInteractions(schedulerService);
    }

    @Test
    void updateStatus_wrongContentType_returns415() throws Exception {
        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.TEXT_PLAIN)
                        .content("hello"))
                .andExpect(status().isUnsupportedMediaType());

        verifyNoInteractions(schedulerService);
    }
}
