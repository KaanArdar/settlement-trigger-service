package com.sportsbook.settlement.messaging.kafka;

import lombok.extern.slf4j.Slf4j;
import lombok.RequiredArgsConstructor;
import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.exception.MessagePublishException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaEventOutcomeProducer {

    @Value("${betting.kafka.event-outcomes-topic}")
    private final String topic;

    private static final long ACK_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper mapper;

    public void publish(EventOutcomeMessage outcome) {
        try {
            String payload = mapper.writeValueAsString(outcome);
            var result = kafka.send(topic, String.valueOf(outcome.eventId()), payload).get(ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("Published {} to Kafka {}-{}@{}", outcome, topic, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
        } catch (JacksonException e) {
            throw new IllegalStateException("Cannot serialise " + outcome, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessagePublishException("Interrupted while publishing to Kafka topic " + topic, e);
        } catch (ExecutionException | TimeoutException e) {
            throw new MessagePublishException("Kafka did not acknowledge the message for topic " + topic, e);
        }
    }
}
