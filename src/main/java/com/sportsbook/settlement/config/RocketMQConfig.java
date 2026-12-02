package com.sportsbook.settlement.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/** Binds {@code betting.rocketmq.*}. The broker connection itself is configured through {@code rocketmq.*}. */
@Configuration
@EnableConfigurationProperties(RocketMQConfig.Settings.class)
public class RocketMQConfig {

    @ConfigurationProperties("betting.rocketmq")
    public record Settings(String settlementTopic, String consumerGroup) {
    }
}
