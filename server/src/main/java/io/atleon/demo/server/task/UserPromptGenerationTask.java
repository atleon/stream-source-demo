package io.atleon.demo.server.task;

import io.atleon.demo.avro.UserPrompt;
import io.atleon.demo.server.service.DemoData;
import io.atleon.demo.server.util.AloSinks;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.spring.streamsource.Sink;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import jakarta.annotation.PreDestroy;

/**
 * For demo purposes, this task periodically produces records to be processed in an imperative
 * stream.
 */
@Component
@ConditionalOnProperty(name = "task.user.prompt.generation.enabled", havingValue = "true", matchIfMissing = true)
public class UserPromptGenerationTask {

    private static final Logger LOGGER = LoggerFactory.getLogger(UserPromptGenerationTask.class);

    private final AloKafkaSender<String, UserPrompt> sender;

    private final String topic;

    private final Sink<ProducerRecord<String, UserPrompt>> sink;

    private final AtomicLong sequence = new AtomicLong(0);

    public UserPromptGenerationTask(
            @Qualifier("kafkaProperties") Map<String, Object> kafkaProperties,
            @Value("${kafka.topics.user.prompt}") String topic) {
        this.sender = buildSender(kafkaProperties);
        this.topic = topic;
        this.sink = AloSinks.sendItemized(1, sender::sendAloRecords);
    }

    @Scheduled(fixedDelayString = "${task.user.prompt.generation.interval}")
    public void produceUserPrompt() throws IOException {
        try {
            var userPrompt = DemoData.userPrompt(sequence.incrementAndGet());
            LOGGER.info("Producing user prompt: {}", userPrompt);
            sink.send(new ProducerRecord<>(topic, userPrompt.getUserId(), userPrompt));
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IOException("Production interrupted", error);
        }
    }

    @PreDestroy
    public void close() {
        // Spring stops fixed-delay executions before destroying this bean.
        sink.complete();
        sender.close();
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
