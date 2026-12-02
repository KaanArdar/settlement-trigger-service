package com.sportsbook.settlement.messaging.rocketmq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sportsbook.settlement.dto.message.BetSettlementMessage;
import com.sportsbook.settlement.exception.MessagePublishException;
import com.sportsbook.settlement.service.BetSettlementService;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.messaging.Message;
import tools.jackson.databind.json.JsonMapper;

class RocketMQBetSettlementProducerTest {

    private final RocketMQTemplate template = mock(RocketMQTemplate.class);
    private final BetSettlementService settlement = mock(BetSettlementService.class);
    private final RocketMQBetSettlementProducer producer =
            new RocketMQBetSettlementProducer(template, JsonMapper.builder().build(), "bet-settlements", settlement);
    private final BetSettlementMessage message = new BetSettlementMessage(7L, 1L, 101L);

    private static SendResult result(SendStatus status) {
        SendResult r = new SendResult();
        r.setSendStatus(status);
        return r;
    }

    @Test
    @SuppressWarnings("unchecked")
    void sendsJsonPayloadWithBetIdAsKey() {
        when(template.syncSend(eq("bet-settlements"), any(Message.class))).thenReturn(result(SendStatus.SEND_OK));

        producer.publish(message);

        ArgumentCaptor<Message<String>> sent = ArgumentCaptor.forClass(Message.class);
        verify(template).syncSend(eq("bet-settlements"), sent.capture());
        assertThat(sent.getValue().getPayload()).isEqualTo("{\"betId\":7,\"eventId\":1,\"actualWinnerId\":101}");
        assertThat(sent.getValue().getHeaders().get("KEYS")).isEqualTo("7");
    }

    @Test
    void nonOkSendStatusIsAFailure() {
        when(template.syncSend(eq("bet-settlements"), any(Message.class))).thenReturn(result(SendStatus.FLUSH_DISK_TIMEOUT));
        assertThatThrownBy(() -> producer.publish(message)).isInstanceOf(MessagePublishException.class);
    }

    @Test
    void brokerErrorIsWrapped() {
        when(template.syncSend(eq("bet-settlements"), any(Message.class))).thenThrow(new IllegalStateException("no route"));
        assertThatThrownBy(() -> producer.publish(message)).isInstanceOf(MessagePublishException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void mockModeLogsAndSettlesInProcessWithoutABroker() {
        var mock = new RocketMQBetSettlementProducer(null, JsonMapper.builder().build(), "bet-settlements", settlement);

        mock.publish(message);

        verify(settlement).settle(message);
    }
}
