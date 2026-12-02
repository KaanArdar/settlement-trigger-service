package com.sportsbook.settlement.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import com.sportsbook.settlement.repository.BetRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class BetSettlementServiceTest {

    private final BetRepository bets = mock(BetRepository.class);
    private final BetSettlementService service = new BetSettlementService(bets);

    private Bet existing(Long pick) {
        Bet bet = new Bet(1L, 1L, 1L, pick, new BigDecimal("10.00"));
        when(bets.findById(1L)).thenReturn(Optional.of(bet));
        return bet;
    }

    @Test
    void settlesWinningBet() {
        Bet bet = existing(101L);
        service.settle(new BetSettlementMessage(1L, 1L, 101L));
        assertThat(bet.getStatus()).isEqualTo(BetStatus.WON);
        assertThat(bet.getSettledAt()).isNotNull();
    }

    @Test
    void settlesLosingBet() {
        Bet bet = existing(102L);
        service.settle(new BetSettlementMessage(1L, 1L, 101L));
        assertThat(bet.getStatus()).isEqualTo(BetStatus.LOST);
    }

    @Test
    void duplicateMessageDoesNotChangeASettledBet() {
        Bet bet = existing(101L);
        service.settle(new BetSettlementMessage(1L, 1L, 101L));
        Instant settledAt = bet.getSettledAt();

        service.settle(new BetSettlementMessage(1L, 1L, 999L)); // conflicting duplicate

        assertThat(bet.getStatus()).isEqualTo(BetStatus.WON);
        assertThat(bet.getSettledAt()).isEqualTo(settledAt);
    }

    @Test
    void unknownBetIsIgnoredInsteadOfFailingForever() {
        when(bets.findById(99L)).thenReturn(Optional.empty());
        service.settle(new BetSettlementMessage(99L, 1L, 101L)); // must not throw
    }
}
