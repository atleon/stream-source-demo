package io.atleon.demo.server.task;

import io.atleon.kafka.ReactiveAdmin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;

import jakarta.annotation.PreDestroy;

/**
 * Periodically queries and logs a consumer group's lag from committed Kafka offsets.
 * The estimate is zero until the first commit. Queries run asynchronously and may overlap.
 */
public abstract class LagLoggingTask {

    private static final Logger LOGGER = LoggerFactory.getLogger(LagLoggingTask.class);

    private final ReactiveAdmin admin;

    private final String consumerGroup;

    public LagLoggingTask(Map<String, Object> kafkaProperties, String consumerGroup) {
        this.admin = ReactiveAdmin.create(kafkaProperties);
        this.consumerGroup = consumerGroup;
    }

    @Scheduled(fixedDelayString = "${task.lag.logging.interval:PT5S}")
    public void run() {
        admin.listTopicPartitionGroupOffsets(consumerGroup)
                .reduce(0L, (sum, offsets) -> sum + offsets.estimateLag())
                .subscribe(this::logTotalLag, error -> LOGGER.error("Failed to log total lag", error));
    }

    @PreDestroy
    public void close() {
        admin.close();
    }

    private void logTotalLag(Long totalLag) {
        LOGGER.info("Total lag for consumerGroup={} is: {}", consumerGroup, totalLag);
    }

    @Component
    @Profile("hybrid")
    @ConditionalOnProperty(name = "task.lag.logging.enabled", havingValue = "true", matchIfMissing = true)
    public static class Hybrid extends LagLoggingTask {

        public Hybrid(
                @Qualifier("kafkaProperties") Map<String, Object> kafkaProperties,
                @Value("${stream.hybrid.llm.group.id}") String consumerGroup) {
            super(kafkaProperties, consumerGroup);
        }
    }

    @Component
    @Profile("imperative")
    @ConditionalOnProperty(name = "task.lag.logging.enabled", havingValue = "true", matchIfMissing = true)
    public static class Imperative extends LagLoggingTask {

        public Imperative(
                @Qualifier("kafkaProperties") Map<String, Object> kafkaProperties,
                @Value("${stream.imperative.llm.group.id}") String consumerGroup) {
            super(kafkaProperties, consumerGroup);
        }
    }
}
