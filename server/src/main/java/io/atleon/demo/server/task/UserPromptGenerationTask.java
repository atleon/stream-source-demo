package io.atleon.demo.server.task;

import io.atleon.demo.avro.UserPrompt;
import io.atleon.demo.server.service.DemoData;
import io.atleon.demo.server.util.AloSinks;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Publishes demo prompts on a virtual thread. After Kafka acknowledges each prompt, the task
 * waits for the configured interval before generating the next one.
 */
@Component
@ConditionalOnProperty(name = "task.user.prompt.generation.enabled", havingValue = "true", matchIfMissing = true)
public class UserPromptGenerationTask implements SmartLifecycle {

    private static final Logger LOGGER = LoggerFactory.getLogger(UserPromptGenerationTask.class);

    private final Map<String, Object> kafkaProperties;

    private final String topic;

    private final Duration interval;

    private final ExecutorService executorService = Executors.newVirtualThreadPerTaskExecutor();

    private final AtomicLong sequence = new AtomicLong(-1);

    public UserPromptGenerationTask(
            @Qualifier("kafkaProperties") Map<String, Object> kafkaProperties,
            @Value("${kafka.topics.user.prompt}") String topic,
            @Value("${task.user.prompt.generation.interval}") Duration interval) {
        this.kafkaProperties = kafkaProperties;
        this.topic = topic;
        this.interval = interval;
    }

    @Override
    public void start() {
        sequence.set(0);
        executorService.execute(() -> {
            var sender = buildSender(kafkaProperties);
            var sink = AloSinks.sendItemized(1, sender::sendAloRecords);
            try (sender) {
                for (; ; ) {
                    var userPrompt = DemoData.userPrompt(sequence.incrementAndGet());
                    LOGGER.info("Producing user prompt: {}", userPrompt);
                    sink.send(new ProducerRecord<>(topic, userPrompt.getUserId(), userPrompt));
                    Thread.sleep(interval);
                }
            } catch (Exception e) {
                LOGGER.info("User prompt generation task shutting down", e);
                sequence.set(-1);
                sink.complete();
            }
        });
    }

    @Override
    public void stop() {
        executorService.shutdownNow();
    }

    @Override
    public boolean isRunning() {
        return !executorService.isShutdown() && sequence.get() >= 0;
    }

    private static AloKafkaSender<String, UserPrompt> buildSender(Map<String, Object> kafkaProperties) {
        return KafkaConfigSource.useClientIdAsName()
                .withAll(kafkaProperties)
                .with(ProducerConfig.CLIENT_ID_CONFIG, UserPromptGenerationTask.class.getSimpleName())
                .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class)
                .as(AloKafkaSender::create);
    }
}
