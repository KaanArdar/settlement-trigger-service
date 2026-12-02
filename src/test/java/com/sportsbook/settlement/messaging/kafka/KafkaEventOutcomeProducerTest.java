package com.sportsbook.settlement.messaging.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.exception.MessagePublishException;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import tools.jackson.databind.json.JsonMapper;

class KafkaEventOutcomeProducerTest {

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final KafkaEventOutcomeProducer producer =
            new KafkaEventOutcomeProducer("event-outcomes", kafka, JsonMapper.builder().build());
    private final EventOutcomeMessage outcome = new EventOutcomeMessage(1L, "A vs B", 101L);

    @Test
    void sendsJsonKeyedByEventId() {
        var metadata = new RecordMetadata(new TopicPartition("event-outcomes", 0), 0, 0, 0, 0, 0);
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(null, metadata)));

        producer.publish(outcome);

        verify(kafka).send("event-outcomes", "1", "{\"eventId\":1,\"eventName\":\"A vs B\",\"eventWinnerId\":101}");
    }

    @Test
    void brokerFailureBecomesMessagePublishException() {
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        assertThatThrownBy(() -> producer.publish(outcome)).isInstanceOf(MessagePublishException.class);
    }
}
