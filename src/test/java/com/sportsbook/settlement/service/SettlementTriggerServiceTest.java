package com.sportsbook.settlement.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.exception.MessagePublishException;
import com.sportsbook.settlement.messaging.rocketmq.RocketMQBetSettlementProducer;
import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import com.sportsbook.settlement.repository.BetRepository;
import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.test.util.ReflectionTestUtils;

class SettlementTriggerServiceTest {

    private final BetRepository bets = mock(BetRepository.class);
    private final RocketMQBetSettlementProducer producer = mock(RocketMQBetSettlementProducer.class);
    private final SettlementTriggerService service = new SettlementTriggerService(bets, producer);

    private static final EventOutcomeMessage OUTCOME = new EventOutcomeMessage(1L, "A vs B", 101L);

    private static Bet bet(long id, Long pick) {
        Bet bet = new Bet(1L, 1L, 1L, pick, new BigDecimal("10.00"));
        ReflectionTestUtils.setField(bet, "id", id);
        return bet;
    }

    @Test
    void publishesOneMessagePerPendingBet() {
        when(bets.findByEventIdAndStatusOrderById(1L, BetStatus.PENDING)).thenReturn(List.of(bet(1, 101L), bet(2, 102L)));

        int count = service.triggerSettlement(OUTCOME);

        assertThat(count).isEqualTo(2);
        InOrder order = inOrder(producer);
        order.verify(producer).publish(new BetSettlementMessage(1L, 1L, 101L));
        order.verify(producer).publish(new BetSettlementMessage(2L, 1L, 101L));
    }

    @Test
    void publishesNothingWhenThereAreNoPendingBets() {
        when(bets.findByEventIdAndStatusOrderById(1L, BetStatus.PENDING)).thenReturn(List.of());

        assertThat(service.triggerSettlement(OUTCOME)).isZero();
        verify(producer, never()).publish(any());
    }

    @Test
    void publishFailurePropagatesSoTheOutcomeIsRedelivered() {
        when(bets.findByEventIdAndStatusOrderById(1L, BetStatus.PENDING)).thenReturn(List.of(bet(1, 101L), bet(2, 102L)));
        doThrow(new MessagePublishException("broker down", null)).when(producer).publish(any());

        assertThatThrownBy(() -> service.triggerSettlement(OUTCOME)).isInstanceOf(MessagePublishException.class);
    }
}
