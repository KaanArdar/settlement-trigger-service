package com.sportsbook.settlement.service;

import lombok.RequiredArgsConstructor;
import com.sportsbook.settlement.dto.message.EventOutcomeMessage;
import com.sportsbook.settlement.messaging.kafka.KafkaEventOutcomeProducer;
import org.springframework.stereotype.Service;


@Service
@RequiredArgsConstructor
public class EventOutcomeService {

    private final KafkaEventOutcomeProducer producer;

    public void publish(EventOutcomeMessage outcome) {
        producer.publish(outcome);
    }
}
