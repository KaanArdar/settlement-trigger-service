package com.sportsbook.settlement;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import com.sportsbook.settlement.model.Bet;
import com.sportsbook.settlement.model.BetStatus;
import com.sportsbook.settlement.repository.BetRepository;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * The real thing: Kafka and RocketMQ (name server + broker) in containers, real producers and consumers.
 *
 * <p>The RocketMQ broker advertises its own address to clients, and the app runs on the host. So the broker is
 * bound to the same free host port it listens on inside the container and advertises 127.0.0.1.
 */
@SpringBootTest(properties = {"betting.seed-demo-data=false", "betting.settlement.page-size=1"})
@AutoConfigureMockMvc
@Testcontainers
class FullStackRocketMqTest {

    private static final DockerImageName ROCKETMQ = DockerImageName.parse("apache/rocketmq:5.3.2");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.0.0"));

    static final int NAMESRV_PORT = freePort();
    static final int BROKER_PORT = freePort();
    static final Network NETWORK = Network.newNetwork();

    static final GenericContainer<?> NAMESRV = new GenericContainer<>(ROCKETMQ)
            .withNetwork(NETWORK).withNetworkAliases("namesrv")
            .withCommand("sh", "mqnamesrv")
            .withEnv("JAVA_OPT_EXT", "-Xms256m -Xmx256m")
            .withExposedPorts(9876)
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                    .withPortBindings(new PortBinding(Ports.Binding.bindPort(NAMESRV_PORT), new ExposedPort(9876))))
            .waitingFor(Wait.forLogMessage(".*boot success.*", 1));

    static final GenericContainer<?> BROKER = new GenericContainer<>(ROCKETMQ)
            .withNetwork(NETWORK)
            .withCommand("sh", "mqbroker", "-n", "namesrv:9876", "-c", "/home/rocketmq/broker.conf")
            .withEnv("JAVA_OPT_EXT", "-Xms512m -Xmx512m")
            .withCopyToContainer(Transferable.of("""
                    brokerClusterName = DefaultCluster
                    brokerName = broker-a
                    brokerId = 0
                    brokerIP1 = 127.0.0.1
                    listenPort = %d
                    autoCreateTopicEnable = true
                    """.formatted(BROKER_PORT)), "/home/rocketmq/broker.conf")
            .withExposedPorts(BROKER_PORT)
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                    .withPortBindings(new PortBinding(Ports.Binding.bindPort(BROKER_PORT), new ExposedPort(BROKER_PORT))))
            .waitingFor(Wait.forLogMessage(".*boot success.*", 1).withStartupTimeout(Duration.ofMinutes(2)));

    static {
        NAMESRV.start();
        BROKER.start();
        try {
            // Create the topic before the app starts, so its consumer can subscribe straight away.
            var result = BROKER.execInContainer("sh", "mqadmin", "updateTopic",
                    "-n", "namesrv:9876", "-b", "127.0.0.1:" + BROKER_PORT, "-t", "bet-settlements");
            if (result.getExitCode() != 0) {
                throw new IllegalStateException("Could not create topic: " + result.getStdout() + result.getStderr());
            }
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @DynamicPropertySource
    static void rocketMq(DynamicPropertyRegistry registry) {
        registry.add("rocketmq.name-server", () -> "127.0.0.1:" + NAMESRV_PORT);
    }

    @Autowired MockMvc mvc;
    @Autowired BetRepository bets;

    private static int freePort() {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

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

    /**
     * A brand-new RocketMQ consumer group starts from the latest offset, so a message sent before the consumer has
     * joined would be skipped. Re-post a throw-away outcome until it settles; the pending bet makes that safe.
     */
    private void waitUntilConsumerIsLive() {
        Bet probe = bet(99L, 101L);
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofSeconds(2)).untilAsserted(() -> {
            postOutcome(99L, 101L);
            assertThat(statusOf(probe)).isEqualTo(BetStatus.WON);
        });
    }

    @Test
    void kafkaOutcomeSettlesBetsThroughRealRocketMq() throws Exception {
        waitUntilConsumerIsLive();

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

        // a conflicting replay of the outcome must not flip anything
        postOutcome(1L, 102L);
        Bet sentinel = bet(5L, 101L);
        postOutcome(5L, 101L);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(statusOf(sentinel)).isEqualTo(BetStatus.WON));
        assertThat(statusOf(winning)).isEqualTo(BetStatus.WON);
        assertThat(statusOf(losing)).isEqualTo(BetStatus.LOST);
    }
}
