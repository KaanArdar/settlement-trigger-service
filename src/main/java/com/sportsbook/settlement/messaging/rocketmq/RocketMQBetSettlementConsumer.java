package com.sportsbook.settlement.messaging.rocketmq;

import lombok.extern.slf4j.Slf4j;
import lombok.RequiredArgsConstructor;
import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.service.BetSettlementService;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Component
@Profile("!" + RocketMQBetSettlementProducer.MOCK_PROFILE)
@RocketMQMessageListener(
        topic = "${betting.rocketmq.settlement-topic}",
        consumerGroup = "${betting.rocketmq.consumer-group}",
        maxReconsumeTimes = 5)
@Slf4j
@RequiredArgsConstructor
public class RocketMQBetSettlementConsumer implements RocketMQListener<String> {

    private final JsonMapper mapper;
    private final BetSettlementService settlement;

    @Override
    public void onMessage(String payload) {
        BetSettlementMessage message;
        try {
            message = mapper.readValue(payload, BetSettlementMessage.class);
        } catch (JacksonException e) {
            log.error("Dropping unreadable settlement message: {}", payload, e);
            return;
        }
        if (message.betId() == null || message.actualWinnerId() == null) {
            log.error("Dropping incomplete settlement message: {}", payload);
            return;
        }
        settlement.settle(message);
    }
}
