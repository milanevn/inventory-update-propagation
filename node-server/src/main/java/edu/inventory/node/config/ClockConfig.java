package edu.inventory.node.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

/**
 * The node's single source of "now" ({@code operation_log.committed_at}, the S3 delay policy, periodic
 * checks). Code must inject this {@link Clock} instead of calling {@code Instant.now()} so that tests can
 * replace it with a simulated clock and move time forward without {@code sleep}.
 */
@Configuration(proxyBeanMethods = false)
public class ClockConfig {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }
}
