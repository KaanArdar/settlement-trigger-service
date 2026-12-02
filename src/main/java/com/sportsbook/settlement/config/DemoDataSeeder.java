package com.sportsbook.settlement.config;

import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.repository.BetRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;


@Component
@ConditionalOnProperty(name = "betting.seed-demo-data", havingValue = "true")
@Slf4j
@RequiredArgsConstructor
class DemoDataSeeder implements ApplicationRunner {

    private final BetRepository bets;

    @Override
    public void run(ApplicationArguments args) {
        Bet alreadySettled = new Bet(4L, 1L, 1L, 102L, new BigDecimal("15.00"));
        alreadySettled.settle(101L, Instant.parse("2026-01-01T00:00:00Z")); // LOST, must never change

        bets.saveAll(List.of(
                new Bet(1L, 1L, 1L, 101L, new BigDecimal("10.00")),
                new Bet(2L, 1L, 1L, 102L, new BigDecimal("25.00")),
                new Bet(3L, 1L, 1L, 101L, new BigDecimal("5.50")),
                alreadySettled,
                new Bet(1L, 2L, 1L, 103L, new BigDecimal("50.00"))));
        log.info("Seeded {} demo bets (event 1: 3 pending + 1 already settled, event 2: 1 pending)", bets.count());
    }
}
