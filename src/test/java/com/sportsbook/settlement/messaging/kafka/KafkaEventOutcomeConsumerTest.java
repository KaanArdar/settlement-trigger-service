package com.sportsbook.settlement.messaging.kafka;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.exception.InvalidEventOutcomeException;
import com.sportsbook.settlement.service.SettlementTriggerService;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class KafkaEventOutcomeConsumerTest {

    private final SettlementTriggerService trigger = mock(SettlementTriggerService.class);
    private final KafkaEventOutcomeConsumer consumer = new KafkaEventOutcomeConsumer(JsonMapper.builder().build(), trigger);

    @Test
    void delegatesValidOutcomeToTheTrigger() {
        consumer.onMessage("{\"eventId\":1,\"eventName\":\"A vs B\",\"eventWinnerId\":101}");
        verify(trigger).triggerSettlement(new EventOutcomeMessage(1L, "A vs B", 101L));
    }

    @Test
    void garbageIsNonRetryable() {
        assertThatThrownBy(() -> consumer.onMessage("not json")).isInstanceOf(InvalidEventOutcomeException.class);
        verify(trigger, never()).triggerSettlement(any());
    }

    @Test
    void incompleteOutcomeIsNonRetryable() {
        assertThatThrownBy(() -> consumer.onMessage("{\"eventId\":1}")).isInstanceOf(InvalidEventOutcomeException.class);
    }
}
