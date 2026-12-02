package com.sportsbook.settlement.repository;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Slice;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

@DataJpaTest
class BetRepositoryTest {

    @Autowired BetRepository bets;
    @Autowired jakarta.persistence.EntityManager em;

    private Bet save(Long event, Long pick) {
        return bets.saveAndFlush(new Bet(1L, event, 1L, pick, new BigDecimal("10.00")));
    }

    @Test
    void pagesThroughOnlyThePendingBetsOfTheGivenEventUsingTheLastIdAsCursor() {
        Bet first = save(1L, 101L);
        Bet settled = save(1L, 102L);
        settled.settle(101L, Instant.now());
        bets.saveAndFlush(settled);
        save(2L, 101L); // another event
        Bet second = save(1L, 101L);
        Bet third = save(1L, 102L);

        Slice<Bet> page1 = bets.findByEventIdAndStatusAndIdGreaterThanOrderById(1L, BetStatus.PENDING, 0L, PageRequest.ofSize(2));
        Slice<Bet> page2 = bets.findByEventIdAndStatusAndIdGreaterThanOrderById(
                1L, BetStatus.PENDING, page1.getContent().get(1).getId(), PageRequest.ofSize(2));

        assertThat(page1.getContent()).extracting(Bet::getId).containsExactly(first.getId(), second.getId());
        assertThat(page1.hasNext()).isTrue();
        assertThat(page2.getContent()).extracting(Bet::getId).containsExactly(third.getId());
        assertThat(page2.hasNext()).isFalse();
    }

    @Test
    void concurrentSettlementFailsWithOptimisticLock() {
        Bet saved = save(1L, 101L);
        em.clear();

        // two "transactions" load the same version
        Bet first = bets.findById(saved.getId()).orElseThrow();
        em.detach(first);
        Bet second = bets.findById(saved.getId()).orElseThrow();
        em.detach(second);

        first.settle(101L, Instant.now());
        bets.saveAndFlush(first);

        second.settle(102L, Instant.now());
        assertThatThrownBy(() -> bets.saveAndFlush(second)).isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }
}
