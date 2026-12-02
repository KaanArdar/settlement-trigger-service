package com.sportsbook.settlement.service;

import lombok.extern.slf4j.Slf4j;
import lombok.RequiredArgsConstructor;
import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.messaging.rocketmq.RocketMQBetSettlementProducer;
import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import com.sportsbook.settlement.repository.BetRepository;
import java.util.List;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class SettlementTriggerService {

    private final BetRepository bets;
    private final RocketMQBetSettlementProducer producer;

    public int triggerSettlement(EventOutcomeMessage outcome) {
        List<Bet> pending = bets.findByEventIdAndStatusOrderById(outcome.eventId(), BetStatus.PENDING);
        if (pending.isEmpty()) {
            log.info("Event {}: no pending bets to settle", outcome.eventId());
            return 0;
        }
        log.info("Event {} ('{}', winner {}): settling {} bet(s)", outcome.eventId(), outcome.eventName(), outcome.eventWinnerId(), pending.size());
        for (Bet bet : pending) {
            producer.publish(new BetSettlementMessage(bet.getId(), outcome.eventId(), outcome.eventWinnerId()));
        }
        return pending.size();
    }

}
