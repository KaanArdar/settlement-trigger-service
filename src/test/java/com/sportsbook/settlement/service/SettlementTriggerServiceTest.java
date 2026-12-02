package com.sportsbook.settlement.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sportsbook.settlement.config.SettlementConfig;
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
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.SliceImpl;
import org.springframework.test.util.ReflectionTestUtils;

class SettlementTriggerServiceTest {

    private static final EventOutcomeMessage OUTCOME = new EventOutcomeMessage(1L, "A vs B", 101L);
    private static final int PAGE_SIZE = 2;

    private final BetRepository bets = mock(BetRepository.class);
    private final RocketMQBetSettlementProducer producer = mock(RocketMQBetSettlementProducer.class);
    private final SettlementTriggerService service =
            new SettlementTriggerService(bets, producer, new SettlementConfig.Settings(PAGE_SIZE));

    private static Bet bet(long id) {
        Bet bet = new Bet(1L, 1L, 1L, 101L, new BigDecimal("10.00"));
        ReflectionTestUtils.setField(bet, "id", id);
        return bet;
    }

    private void page(long afterId, boolean hasNext, Bet... pageBets) {
        when(bets.findByEventIdAndStatusAndIdGreaterThanOrderById(
                eq(1L), eq(BetStatus.PENDING), eq(afterId), eq(PageRequest.ofSize(PAGE_SIZE))))
                .thenReturn(new SliceImpl<>(List.of(pageBets), PageRequest.ofSize(PAGE_SIZE), hasNext));
    }

    @Test
    void readsAndPublishesPageByPageUsingTheLastIdAsCursor() {
        page(0, true, bet(1), bet(2));
        page(2, true, bet(3), bet(4));
        page(4, false, bet(5));

        int count = service.triggerSettlement(OUTCOME);

        assertThat(count).isEqualTo(5);
        InOrder order = inOrder(producer);
        for (long id = 1; id <= 5; id++) {
            order.verify(producer).publish(new BetSettlementMessage(id, 1L, 101L));
        }
        verify(bets, times(3)).findByEventIdAndStatusAndIdGreaterThanOrderById(any(), any(), anyLong(), any());
    }

    @Test
    void aFullLastPageNeedsNoExtraQuery() {
        page(0, false, bet(1), bet(2));

        assertThat(service.triggerSettlement(OUTCOME)).isEqualTo(2);
        verify(bets, times(1)).findByEventIdAndStatusAndIdGreaterThanOrderById(any(), any(), anyLong(), any());
    }

    @Test
    void publishesNothingWhenThereAreNoPendingBets() {
        page(0, false);

        assertThat(service.triggerSettlement(OUTCOME)).isZero();
        verify(producer, never()).publish(any());
    }

    @Test
    void publishFailurePropagatesSoTheOutcomeIsRedelivered() {
        page(0, true, bet(1), bet(2));
        doThrow(new MessagePublishException("broker down", null)).when(producer).publish(any());

        assertThatThrownBy(() -> service.triggerSettlement(OUTCOME)).isInstanceOf(MessagePublishException.class);
        verify(bets, times(1)).findByEventIdAndStatusAndIdGreaterThanOrderById(any(), any(), anyLong(), any());
    }
}
