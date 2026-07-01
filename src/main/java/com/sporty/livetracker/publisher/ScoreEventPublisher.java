package com.sporty.livetracker.publisher;

import com.sporty.livetracker.model.message.ScoreMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Service
@RequiredArgsConstructor
public class ScoreEventPublisher {

    private final KafkaTemplate<String, ScoreMessage> kafkaTemplate;

    @Value("${kafka.topic.score-updates}")
    private String topic;

    @Value("${kafka.publisher.send-timeout-seconds:10}")
    private long sendTimeoutSeconds;

    @Retryable(
            retryFor = KafkaException.class,
            maxAttempts = 3,
            backoff = @Backoff(delay = 500, multiplier = 2)
    )
    public void publish(ScoreMessage message) {
        try {
            // Block so transport failures (broker down, timeout, etc.) surface here
            // and trigger @Retryable. Each polling task runs on its own scheduler
            // thread, so blocking does not impact other events.
            SendResult<String, ScoreMessage> result = kafkaTemplate
                    .send(topic, message.eventId(), message)
                    .get(sendTimeoutSeconds, TimeUnit.SECONDS);

            log.info("Published score update for eventId={} to partition={} offset={}",
                    message.eventId(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (ExecutionException e) {
            log.warn("Kafka send failed for eventId={}: {}", message.eventId(), e.getCause().getMessage());
            throw new KafkaException("Kafka send failed for eventId=" + message.eventId(), e.getCause());
        } catch (TimeoutException e) {
            log.warn("Kafka send timed out for eventId={} after {}s", message.eventId(), sendTimeoutSeconds);
            throw new KafkaException("Kafka send timed out for eventId=" + message.eventId(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaException("Interrupted while sending eventId=" + message.eventId(), e);
        }
    }

    @Recover
    public void recover(Exception ex, ScoreMessage message) {
        log.error("All retry attempts exhausted for eventId={}. Message dropped: {}. Cause: {}",
                message.eventId(), message, ex.getMessage());
    }
}
