package com.sporty.livetracker.publisher;

import com.sporty.livetracker.model.message.ScoreMessage;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.retry.annotation.EnableRetry;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * Verifies the {@link org.springframework.retry.annotation.Retryable @Retryable}
 * contract on {@link ScoreEventPublisher} — that publish retries the configured
 * number of attempts on failure and then hands off to @Recover instead of
 * propagating the exception. The pure Mockito unit test bypasses the Spring
 * proxy so this behavior must be verified via a Spring context.
 */
@SpringJUnitConfig(ScoreEventPublisherRetryTest.TestConfig.class)
@TestPropertySource(properties = {
        "kafka.topic.score-updates=score-updates",
        "kafka.publisher.send-timeout-seconds=1"
})
class ScoreEventPublisherRetryTest {

    @Configuration
    @EnableRetry
    static class TestConfig {
        @Bean
        ScoreEventPublisher scoreEventPublisher(KafkaTemplate<String, ScoreMessage> template) {
            return new ScoreEventPublisher(template);
        }
    }

    @MockBean
    private KafkaTemplate<String, ScoreMessage> kafkaTemplate;

    @Autowired
    private ScoreEventPublisher publisher;

    private final ScoreMessage testMessage = new ScoreMessage("event-1", "2:1", Instant.now());

    @BeforeEach
    void reset() {
        clearInvocations(kafkaTemplate);
    }

    @Test
    void publish_persistentFailure_retriesThreeTimesThenRecovers() {
        CompletableFuture<SendResult<String, ScoreMessage>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("broker unreachable"));
        when(kafkaTemplate.send(anyString(), anyString(), any(ScoreMessage.class)))
                .thenReturn(failed);

        // No exception expected — @Recover swallows after retries are exhausted.
        publisher.publish(testMessage);

        verify(kafkaTemplate, times(3)).send("score-updates", "event-1", testMessage);
    }

    @Test
    void publish_succeedsAfterTwoFailures_doesNotInvokeRecover() {
        CompletableFuture<SendResult<String, ScoreMessage>> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("transient"));
        RecordMetadata metadata = new RecordMetadata(new TopicPartition("score-updates", 0), 0, 0, 0, 0, 0);
        CompletableFuture<SendResult<String, ScoreMessage>> success =
                CompletableFuture.completedFuture(new SendResult<>(null, metadata));

        when(kafkaTemplate.send(anyString(), anyString(), any(ScoreMessage.class)))
                .thenReturn(failed)
                .thenReturn(failed)
                .thenReturn(success);

        publisher.publish(testMessage);

        verify(kafkaTemplate, times(3)).send("score-updates", "event-1", testMessage);
    }
}
