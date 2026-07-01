package com.sporty.livetracker.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.sporty.livetracker.model.dto.EventStatus;
import com.sporty.livetracker.model.dto.request.EventStatusRequest;
import com.sporty.livetracker.model.message.ScoreMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.stereotype.Component;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = "score-updates")
@Import(LiveTrackerIntegrationTest.TestKafkaConsumer.class)
class LiveTrackerIntegrationTest {

    static WireMockServer wireMock;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private TestKafkaConsumer testConsumer;

    @BeforeAll
    static void startWireMock() {
        wireMock = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        wireMock.start();
    }

    @AfterAll
    static void stopWireMock() {
        wireMock.stop();
    }

    @BeforeEach
    void resetState() {
        wireMock.resetAll();
        testConsumer.records.clear();
    }

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("score-api.base-url", () -> "http://localhost:" + wireMock.port());
        registry.add("spring.kafka.consumer.key-deserializer",
                () -> "org.apache.kafka.common.serialization.StringDeserializer");
        registry.add("spring.kafka.consumer.value-deserializer",
                () -> "org.springframework.kafka.support.serializer.JsonDeserializer");
        registry.add("spring.kafka.consumer.properties.spring.json.value.default.type",
                () -> "com.sporty.livetracker.model.message.ScoreMessage");
        registry.add("spring.kafka.consumer.properties.spring.json.use.type.headers", () -> "false");
        registry.add("spring.kafka.consumer.properties.spring.json.trusted.packages", () -> "*");
        registry.add("spring.kafka.consumer.auto-offset-reset", () -> "earliest");
    }

    @Test
    void fullFlow_markLive_receivesScoreMessageOnKafka() throws Exception {
        wireMock.stubFor(get(urlEqualTo("/scores/test-event"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"eventId\":\"test-event\",\"currentScore\":\"3:1\"}")));

        markLive("test-event");

        // First poll fires at delay=0, so the message arrives within a few seconds.
        ConsumerRecord<String, ScoreMessage> record = testConsumer.records.poll(15, TimeUnit.SECONDS);

        assertThat(record).isNotNull();
        assertThat(record.value().eventId()).isEqualTo("test-event");
        assertThat(record.value().currentScore()).isEqualTo("3:1");
        assertThat(record.value().timestamp()).isNotNull();

        wireMock.verify(getRequestedFor(urlEqualTo("/scores/test-event")));

        markNotLive("test-event");
    }

    @Test
    void apiReturns500_pollingSurvives_andNoMessagePublished() throws Exception {
        wireMock.stubFor(get(urlMatching("/scores/.*"))
                .willReturn(aResponse().withStatus(500)));

        markLive("failing-event");

        // No message should ever be published because the API keeps failing.
        ConsumerRecord<String, ScoreMessage> record = testConsumer.records.poll(3, TimeUnit.SECONDS);
        assertThat(record).isNull();

        // But polling must have happened at least once (proves the task didn't
        // die after the first error — the scheduler is still alive).
        wireMock.verify(moreThanOrExactly(1), getRequestedFor(urlMatching("/scores/.*")));

        markNotLive("failing-event");
    }

    @Test
    void apiReturnsMalformedJson_pollingSurvives_andNoMessagePublished() throws Exception {
        wireMock.stubFor(get(urlMatching("/scores/.*"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("not json at all")));

        markLive("broken-event");

        ConsumerRecord<String, ScoreMessage> record = testConsumer.records.poll(3, TimeUnit.SECONDS);
        assertThat(record).isNull();
        wireMock.verify(moreThanOrExactly(1), getRequestedFor(urlMatching("/scores/.*")));

        markNotLive("broken-event");
    }

    @Test
    void markNotLive_unknownEvent_doesNotPollOrPublish() throws Exception {
        markNotLive("never-live");

        ConsumerRecord<String, ScoreMessage> record = testConsumer.records.poll(2, TimeUnit.SECONDS);
        assertThat(record).isNull();
        wireMock.verify(0, getRequestedFor(urlMatching("/scores/.*")));
    }

    private void markLive(String eventId) throws Exception {
        sendStatus(eventId, EventStatus.LIVE);
    }

    private void markNotLive(String eventId) throws Exception {
        sendStatus(eventId, EventStatus.NOT_LIVE);
    }

    private void sendStatus(String eventId, EventStatus status) throws Exception {
        EventStatusRequest request = new EventStatusRequest(eventId, status);
        mockMvc.perform(post("/events/status")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk());
    }

    // In-process Kafka consumer that collects received messages for assertions
    @Component
    static class TestKafkaConsumer {
        final LinkedBlockingQueue<ConsumerRecord<String, ScoreMessage>> records = new LinkedBlockingQueue<>();

        @KafkaListener(topics = "score-updates", groupId = "test-group")
        void consume(ConsumerRecord<String, ScoreMessage> record) {
            records.add(record);
        }
    }
}
