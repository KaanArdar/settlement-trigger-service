package com.sportsbook.settlement.messaging.rocketmq;

import com.sportsbook.settlement.config.RocketMQConfig;
import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.exception.MessagePublishException;
import com.sportsbook.settlement.service.BetSettlementService;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.apache.rocketmq.spring.support.RocketMQHeaders;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Slf4j
@Component
public class RocketMQBetSettlementProducer {

    static final String MOCK_PROFILE = "mock-rocketmq";

    private final RocketMQTemplate rocketMq;
    private final JsonMapper mapper;
    private final String topic;
    private final BetSettlementService mockTarget;

    @Autowired
    public RocketMQBetSettlementProducer(ObjectProvider<RocketMQTemplate> rocketMq, JsonMapper mapper,
                                         RocketMQConfig.Settings settings, BetSettlementService settlement,
                                         Environment environment) {
        this(environment.matchesProfiles(MOCK_PROFILE) ? null : rocketMq.getObject(),
                mapper, settings.settlementTopic(), settlement);
    }

    public RocketMQBetSettlementProducer(RocketMQTemplate rocketMq, JsonMapper mapper, String topic,
                                         BetSettlementService mockTarget) {
        this.rocketMq = rocketMq;
        this.mapper = mapper;
        this.topic = topic;
        this.mockTarget = mockTarget;
    }

    public void publish(BetSettlementMessage message) {
        if (rocketMq == null) {
            log.info("[MOCK RocketMQ] would send to {}: {}", topic, message);
            mockTarget.settle(message);
            return;
        }
        String payload;
        try {
            payload = mapper.writeValueAsString(message);
        } catch (JacksonException e) {
            throw new IllegalStateException("Cannot serialise " + message, e);
        }

        Message<String> springMessage = MessageBuilder.withPayload(payload)
                .setHeader(RocketMQHeaders.KEYS, String.valueOf(message.betId()))
                .build();
        try {
            var result = rocketMq.syncSend(topic, springMessage);
            if (result.getSendStatus() != SendStatus.SEND_OK) {
                throw new MessagePublishException("RocketMQ returned " + result.getSendStatus() + " for " + message, null);
            }
            log.info("Sent settlement message {} to RocketMQ topic {}", message, topic);
        } catch (MessagePublishException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new MessagePublishException("Could not send " + message + " to RocketMQ topic " + topic, e);
        }
    }
}
