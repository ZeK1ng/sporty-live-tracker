package com.sporty.livetracker.publisher;

import com.sporty.livetracker.model.message.ScoreMessage;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ScoreEventPublisherTest {

    private static final String TOPIC = "score-updates";
    private static final String EVENT_ID = "event-1";

    @Mock
    private KafkaTemplate<String, ScoreMessage> kafkaTemplate;

    @InjectMocks
    private ScoreEventPublisher publisher;

    private final ScoreMessage testMessage = new ScoreMessage(EVENT_ID, "2:1", Instant.now());

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(publisher, "topic", TOPIC);
        ReflectionTestUtils.setField(publisher, "sendTimeoutSeconds", 10L);
    }

    @Test
    void publish_successfulSend_completesNormally() {
        RecordMetadata metadata = new RecordMetadata(new TopicPartition(TOPIC, 0), 0, 0, 0, 0, 0);
        SendResult<String, ScoreMessage> sendResult = new SendResult<>(null, metadata);
        when(kafkaTemplate.send(TOPIC, EVENT_ID, testMessage))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        publisher.publish(testMessage);

        verify(kafkaTemplate).send(TOPIC, EVENT_ID, testMessage);
    }

    @Test
    void publish_failedSend_throwsKafkaException() {
        CompletableFuture<SendResult<String, ScoreMessage>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Kafka broker unreachable"));
        when(kafkaTemplate.send(TOPIC, EVENT_ID, testMessage)).thenReturn(failedFuture);

        // Unit test bypasses Spring proxy, so @Retryable does not engage here.
        // We verify the method surfaces the failure so the retry layer can catch it.
        assertThatThrownBy(() -> publisher.publish(testMessage))
                .isInstanceOf(KafkaException.class)
                .hasMessageContaining(EVENT_ID);

        verify(kafkaTemplate).send(TOPIC, EVENT_ID, testMessage);
    }

    @Test
    void publish_sendTimesOut_throwsKafkaException() {
        // Use a tiny timeout so the test stays fast.
        ReflectionTestUtils.setField(publisher, "sendTimeoutSeconds", 1L);
        // Never-completing future forces .get(timeout) to throw TimeoutException.
        when(kafkaTemplate.send(TOPIC, EVENT_ID, testMessage)).thenReturn(new CompletableFuture<>());

        assertThatThrownBy(() -> publisher.publish(testMessage))
                .isInstanceOf(KafkaException.class)
                .hasMessageContaining("timed out")
                .hasMessageContaining(EVENT_ID);
    }

    @Test
    void recover_doesNotThrow() {
        publisher.recover(new RuntimeException("exhausted"), testMessage);
    }
}
