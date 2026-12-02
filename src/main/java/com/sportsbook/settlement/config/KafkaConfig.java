package com.sportsbook.settlement.config;

import com.sportsbook.settlement.exception.InvalidEventOutcomeException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
public class KafkaConfig {

    @Bean
    NewTopic eventOutcomesTopic(@Value("${betting.kafka.event-outcomes-topic}") String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic deadLetterTopic(@Value("${betting.kafka.dead-letter-topic}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaOperations<Object, Object> kafka,
                                          @Value("${betting.kafka.dead-letter-topic}") String deadLetterTopic,
                                          @Value("${betting.kafka.retry.initial-interval-ms:1000}") long initialIntervalMs,
                                          @Value("${betting.kafka.retry.max-retries:5}") int maxRetries) {
        var recoverer = new DeadLetterPublishingRecoverer(kafka,
                (record, exception) -> new TopicPartition(deadLetterTopic, -1));
        var backOff = new ExponentialBackOff(initialIntervalMs, 2.0);
        backOff.setMaxAttempts(maxRetries);
        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(InvalidEventOutcomeException.class);
        return handler;
    }
}
