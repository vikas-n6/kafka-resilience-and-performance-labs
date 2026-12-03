package com.paymentlab.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig.SlidingWindowType;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * Module 7: a programmatically-configured Resilience4j circuit breaker around
 * the external scoring call.
 *
 * CLOSED  -> calls pass through; failures counted in a sliding window.
 * OPEN    -> once >50% of the last 10 calls failed, the breaker trips: further
 *            calls fail FAST with CallNotPermittedException (the dependency is
 *            not even touched — this is what stops a struggling dependency from
 *            being hammered and stops threads piling up on it).
 * HALF_OPEN-> after 2s it admits a few trial calls; if they pass it CLOSES,
 *            otherwise it re-OPENS.
 *
 * Metrics are bound to Micrometer (resilience4j.circuitbreaker.*).
 */
@Configuration
public class CircuitBreakerConfig {

    public static final String SCORING = "externalScoring";

    @Bean
    public CircuitBreakerRegistry circuitBreakerRegistry(MeterRegistry meterRegistry) {
        var config = io.github.resilience4j.circuitbreaker.CircuitBreakerConfig.custom()
                .slidingWindowType(SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(10)
                .minimumNumberOfCalls(5)
                .failureRateThreshold(50f)
                .waitDurationInOpenState(Duration.ofSeconds(2))
                .permittedNumberOfCallsInHalfOpenState(3)
                .build();

        var registry = CircuitBreakerRegistry.of(config);
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meterRegistry);
        return registry;
    }

    @Bean
    public CircuitBreaker scoringCircuitBreaker(CircuitBreakerRegistry registry) {
        return registry.circuitBreaker(SCORING);
    }
}
