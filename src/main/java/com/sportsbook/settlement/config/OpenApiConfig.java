package com.sportsbook.settlement.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    OpenAPI settlementOpenApi() {
        return new OpenAPI().info(new Info()
                .title("Bet Settlement Trigger Service")
                .version("v1")
                .description("Publish an event outcome to Kafka; matching bets are settled through RocketMQ. "
                        + "Settlement is asynchronous: the result is visible in the application log."));
    }
}
