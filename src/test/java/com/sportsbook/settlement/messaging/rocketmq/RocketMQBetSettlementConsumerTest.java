package com.sportsbook.settlement.messaging.rocketmq;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.service.BetSettlementService;
import org.junit.jupiter.api.Test;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import tools.jackson.databind.json.JsonMapper;

class RocketMQBetSettlementConsumerTest {

    private final BetSettlementService settlement = mock(BetSettlementService.class);
    private final RocketMQBetSettlementConsumer consumer =
            new RocketMQBetSettlementConsumer(JsonMapper.builder().build(), settlement);

    @Test
    void delegatesValidMessage() {
        consumer.onMessage("{\"betId\":7,\"eventId\":1,\"actualWinnerId\":101}");
        verify(settlement).settle(new BetSettlementMessage(7L, 1L, 101L));
    }

    @Test
    void unreadableAndIncompleteMessagesAreDroppedNotSettled() {
        consumer.onMessage("garbage");
        consumer.onMessage("{\"eventId\":1}");
        verify(settlement, never()).settle(any());
    }

    @Test
    void processingFailurePropagatesSoRocketMqRedelivers() {
        doThrow(new ObjectOptimisticLockingFailureException("Bet", 7L)).when(settlement).settle(any());
        assertThatThrownBy(() -> consumer.onMessage("{\"betId\":7,\"eventId\":1,\"actualWinnerId\":101}"))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }
}
