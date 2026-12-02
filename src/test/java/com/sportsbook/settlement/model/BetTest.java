package com.sportsbook.settlement.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class BetTest {

    private static final Instant NOW = Instant.parse("2026-11-30T12:00:00Z");

    private static Bet betOn(Long winner) {
        return new Bet(1L, 1L, 1L, winner, new BigDecimal("10.00"));
    }

    @Test
    void newBetIsPending() {
        Bet bet = betOn(101L);
        assertThat(bet.getStatus()).isEqualTo(BetStatus.PENDING);
        assertThat(bet.getSettledAt()).isNull();
    }

    @Test
    void settlesAsWonWhenPickedWinnerMatches() {
        Bet bet = betOn(101L);
        assertThat(bet.settle(101L, NOW)).isTrue();
        assertThat(bet.getStatus()).isEqualTo(BetStatus.WON);
        assertThat(bet.getSettledAt()).isEqualTo(NOW);
    }

    @Test
    void settlesAsLostWhenPickedWinnerDiffers() {
        Bet bet = betOn(102L);
        assertThat(bet.settle(101L, NOW)).isTrue();
        assertThat(bet.getStatus()).isEqualTo(BetStatus.LOST);
    }

    @Test
    void settledBetIsNeverChanged() {
        Bet bet = betOn(101L);
        bet.settle(101L, NOW);

        assertThat(bet.settle(999L, NOW.plusSeconds(60))).isFalse();

        assertThat(bet.getStatus()).isEqualTo(BetStatus.WON);
        assertThat(bet.getSettledAt()).isEqualTo(NOW);
    }
}
