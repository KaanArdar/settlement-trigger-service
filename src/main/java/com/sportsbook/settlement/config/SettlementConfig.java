package com.sportsbook.settlement.config;

import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

@Configuration
@EnableConfigurationProperties(SettlementConfig.Settings.class)
public class SettlementConfig {

    @Validated
    @ConfigurationProperties("betting.settlement")
    public record Settings(@DefaultValue("500") @Positive int pageSize) {
    }

}
