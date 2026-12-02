package com.sportsbook.settlement;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import com.sportsbook.settlement.repository.BetRepository;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/** Real Kafka (Testcontainers) with the mock-rocketmq fallback profile: the whole flow without a RocketMQ broker. */
@SpringBootTest(properties = {
        "betting.seed-demo-data=false",
        "betting.settlement.page-size=1",
        "betting.kafka.retry.initial-interval-ms=50",
        "betting.kafka.retry.max-retries=2"})
@AutoConfigureMockMvc
@ActiveProfiles("mock-rocketmq")
@Testcontainers
class KafkaFlowMockRocketMqTest {

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.0.0"));

    @Autowired MockMvc mvc;
    @Autowired BetRepository bets;
    @Autowired KafkaTemplate<String, String> kafkaTemplate;

    private Bet bet(Long event, Long pick) {
        return bets.save(new Bet(1L, event, 1L, pick, new BigDecimal("10.00")));
    }

    private BetStatus statusOf(Bet bet) {
        return bets.findById(bet.getId()).orElseThrow().getStatus();
    }

    private void postOutcome(Long eventId, Long winner) throws Exception {
        mvc.perform(post("/api/v1/event-outcomes").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"eventId\":%d,\"eventName\":\"x\",\"eventWinnerId\":%d}".formatted(eventId, winner)))
                .andExpect(status().isAccepted());
    }

    @Test
    void outcomeSettlesWinningAndLosingBetsOnlyForThatEvent() throws Exception {
        Bet winning = bet(1L, 101L);
        Bet losing = bet(1L, 102L);
        Bet unrelated = bet(2L, 101L);
        Bet alreadySettled = bet(1L, 102L);
        alreadySettled.settle(102L, Instant.parse("2026-01-01T00:00:00Z")); // WON, must stay WON
        bets.save(alreadySettled);

        postOutcome(1L, 101L);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(statusOf(winning)).isEqualTo(BetStatus.WON);
            assertThat(statusOf(losing)).isEqualTo(BetStatus.LOST);
        });
        assertThat(statusOf(unrelated)).isEqualTo(BetStatus.PENDING);
        assertThat(statusOf(alreadySettled)).isEqualTo(BetStatus.WON);
    }

    @Test
    void conflictingDuplicateOutcomeDoesNotChangeSettledBets() throws Exception {
        Bet first = bet(3L, 101L);
        postOutcome(3L, 101L);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(statusOf(first)).isEqualTo(BetStatus.WON));

        postOutcome(3L, 999L); // conflicting replay
        Bet sentinel = bet(4L, 101L);
        postOutcome(4L, 101L); // same consumer, handled after the replay
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(statusOf(sentinel)).isEqualTo(BetStatus.WON));

        assertThat(statusOf(first)).isEqualTo(BetStatus.WON);
    }

    @Test
    void unreadableMessageGoesToTheDeadLetterTopic() {
        String garbage = "this is not json " + System.nanoTime();
        kafkaTemplate.send("event-outcomes", "bad-key", garbage);

        Map<String, Object> props = KafkaTestUtils.consumerProps(kafka.getBootstrapServers(), "dlt-test-" + System.nanoTime(), "true");
        props.put("auto.offset.reset", "earliest");
        try (var consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of("event-outcomes.DLT"));
            List<String> values = new ArrayList<>();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(rec -> values.add(rec.value()));
                assertThat(values).as("garbage message parked on DLT").contains(garbage);
            });
        }
    }
}
