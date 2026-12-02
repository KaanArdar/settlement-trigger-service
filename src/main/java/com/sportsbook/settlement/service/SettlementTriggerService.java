package com.sportsbook.settlement.service;

import com.sportsbook.settlement.config.SettlementConfig;
import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.messaging.rocketmq.RocketMQBetSettlementProducer;
import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import com.sportsbook.settlement.repository.BetRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Slice;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class SettlementTriggerService {

    private final BetRepository bets;
    private final RocketMQBetSettlementProducer producer;
    private final SettlementConfig.Settings settings;

    /**
     * Publishes one settlement message per PENDING bet of the event. The bets are read page by page
     * ({@code betting.settlement.page-size}) instead of all at once. Any publish failure propagates, which makes Kafka
     * redeliver the outcome (already settled bets are no longer PENDING, so they are skipped).
     *
     * @return the number of settlement messages sent
     */
    public int triggerSettlement(EventOutcomeMessage outcome) {
        int total = 0;
        long afterId = 0;
        boolean hasNext = true;
        while (hasNext) {
            Slice<Bet> page = bets.findByEventIdAndStatusAndIdGreaterThanOrderById(
                    outcome.eventId(), BetStatus.PENDING, afterId, PageRequest.ofSize(settings.pageSize()));
            for (Bet bet : page) {
                producer.publish(new BetSettlementMessage(bet.getId(), outcome.eventId(), outcome.eventWinnerId()));
            }
            total += page.getNumberOfElements();
            hasNext = page.hasNext();
            if (hasNext) {
                afterId = page.getContent().getLast().getId();
            }
        }

        if (total == 0) {
            log.info("Event {}: no pending bets to settle", outcome.eventId());
        } else {
            log.info("Event {} ('{}', winner {}): sent {} settlement message(s)",
                    outcome.eventId(), outcome.eventName(), outcome.eventWinnerId(), total);
        }
        return total;
    }
}
