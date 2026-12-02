package com.sportsbook.settlement.service;

import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.repository.BetRepository;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
@RequiredArgsConstructor
public class BetSettlementService {

    private final BetRepository bets;

    @Transactional
    public void settle(BetSettlementMessage message) {
        Bet bet = bets.findById(message.betId()).orElse(null);
        if (bet == null) {
            log.warn("Bet {} not found, ignoring settlement message {}", message.betId(), message);
            return;
        }
        if (bet.settle(message.actualWinnerId(), Instant.now())) {
            log.info("Settled bet {} (user {}, amount {}) as {}", bet.getId(), bet.getUserId(), bet.getBetAmount(), bet.getStatus());
        } else {
            log.info("Bet {} already settled as {}, ignoring duplicate message", bet.getId(), bet.getStatus());
        }
    }
}
