package com.sportsbook.settlement.messaging.kafka;

import lombok.extern.slf4j.Slf4j;
import lombok.RequiredArgsConstructor;
import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.exception.InvalidEventOutcomeException;
import com.sportsbook.settlement.service.SettlementTriggerService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaEventOutcomeConsumer {

    private final JsonMapper mapper;
    private final SettlementTriggerService trigger;

    @KafkaListener(topics = "${betting.kafka.event-outcomes-topic}")
    public void onMessage(String payload) {
        EventOutcomeMessage outcome = parse(payload);
        log.info("Received event outcome {}", outcome);
        trigger.triggerSettlement(outcome);
    }

    private EventOutcomeMessage parse(String payload) {
        EventOutcomeMessage outcome;
        try {
            outcome = mapper.readValue(payload, EventOutcomeMessage.class);
        } catch (JacksonException e) {
            throw new InvalidEventOutcomeException("Unreadable event outcome: " + payload, e);
        }
        if (outcome.eventId() == null || outcome.eventWinnerId() == null || isBlank(outcome.eventName())) {
            throw new InvalidEventOutcomeException("Incomplete event outcome: " + payload, null);
        }
        return outcome;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
