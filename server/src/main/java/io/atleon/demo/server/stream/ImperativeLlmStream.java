package io.atleon.demo.server.stream;

import io.atleon.core.Alo;
import io.atleon.demo.avro.LlmResponse;
import io.atleon.demo.avro.UserPrompt;
import io.atleon.demo.server.service.DemoData;
import io.atleon.demo.server.util.AloSinks;
import io.atleon.demo.server.util.ReactorAdapter;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.spring.streamsource.Sink;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

@Component
@Profile("imperative")
public class ImperativeLlmStream implements SmartLifecycle {

    private static final Logger LOGGER = LoggerFactory.getLogger(ImperativeLlmStream.class);

    private final Map<String, Object> kafkaProperties;

    private final String userPromptTopic;

    private final String llmResponseTopic;

    private final String consumerGroup;

    private volatile @Nullable ExecutorService executorService = null;

    public ImperativeLlmStream(
            @Qualifier("kafkaProperties") Map<String, Object> kafkaProperties,
            @Value("${kafka.topics.user.prompt}") String userPromptTopic,
            @Value("${kafka.topics.llm.response}") String llmResponseTopic,
            @Value("${stream.imperative.llm.group.id}") String consumerGroup) {
        this.kafkaProperties = kafkaProperties;
        this.userPromptTopic = userPromptTopic;
        this.llmResponseTopic = llmResponseTopic;
        this.consumerGroup = consumerGroup;
    }

    @Override
    public synchronized void start() {
        stop(); // For posterity; just ensure no dangling executions.
        ExecutorService nvExecutorService = Executors.newVirtualThreadPerTaskExecutor();
        executorService = nvExecutorService;
        Consumer<Throwable> prematureErrorHandler = error -> {
            if (stop(nvExecutorService)) {
                // Could consider triggering/scheduling restart in this block
                LOGGER.error("Imperative stream processing failed", error);
            }
        };
        runOn(nvExecutorService, () -> run(nvExecutorService, prematureErrorHandler), ExecutorService::shutdown);
    }

    @Override
    public synchronized void stop() {
        stop(executorService);
    }

    @Override
    public boolean isRunning() {
        ExecutorService nvExecutorService = executorService;
        return nvExecutorService != null && !nvExecutorService.isTerminated();
    }

    private synchronized boolean stop(ExecutorService nvExecutorService) {
        if (executorService == nvExecutorService && nvExecutorService != null) {
            executorService = null;
            nvExecutorService.shutdownNow();
            return true;
        } else {
            return false;
        }
    }

    private void run(Executor executor, Consumer<Throwable> prematureErrorHandler) {
        var sender = buildKafkaSender();
        var sink = AloSinks.send(128, sender::sendAloRecords, executor, prematureErrorHandler);

        try (var source = ReactorAdapter.toSource(buildKafkaReceiver().receiveAloRecords(userPromptTopic))) {
            while (source.receiveNext()) {
                Alo<ConsumerRecord<String, UserPrompt>> userPromptRecord = source.next();
                // Run in context to activate (e.g.) observability
                userPromptRecord.runInContext(() -> process(userPromptRecord, sink));
            }
        } catch (Throwable error) {
            if (error instanceof InterruptedException || Thread.currentThread().isInterrupted()) {
                LOGGER.info("Imperative stream processing cancelled", error);
            } else {
                prematureErrorHandler.accept(error);
            }
        } finally {
            sink.complete();
            sender.close();
        }
    }

    private void process(
            Alo<ConsumerRecord<String, UserPrompt>> userPromptRecord,
            Sink<Alo<ProducerRecord<String, LlmResponse>>> sink) {
        try {
            var llmResponseRecord = userPromptRecord.map(this::process);
            LOGGER.info("Producing LLM response: {}", llmResponseRecord.get().value());
            sink.send(llmResponseRecord);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            Alo.nacknowledge(userPromptRecord, new CompletionException("Producer interrupted", error));
        } catch (Throwable error) {
            Alo.nacknowledge(userPromptRecord, error);
        }
    }

    private ProducerRecord<String, LlmResponse> process(ConsumerRecord<String, UserPrompt> userPromptRecord) {
        try {
            var llmResponse = DemoData.llmResponse(userPromptRecord.value());
            return new ProducerRecord<>(llmResponseTopic, llmResponse.getUserId(), llmResponse);
        } catch (IOException error) {
            throw new CompletionException("Processing failed", error);
        }
    }

    private AloKafkaSender<String, LlmResponse> buildKafkaSender() {
        return KafkaConfigSource.useClientIdAsName()
                .withAll(kafkaProperties)
                .with(ProducerConfig.CLIENT_ID_CONFIG, ImperativeLlmStream.class.getSimpleName())
                .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class)
                .as(AloKafkaSender::create);
    }

    private AloKafkaReceiver<String, UserPrompt> buildKafkaReceiver() {
        return KafkaConfigSource.useClientIdAsName()
                .withAll(kafkaProperties)
                .with(ConsumerConfig.CLIENT_ID_CONFIG, ImperativeLlmStream.class.getSimpleName())
                .with(ConsumerConfig.GROUP_ID_CONFIG, consumerGroup)
                .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                .with(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
                .with(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class)
                .with(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true)
                .with(KafkaAvroDeserializerConfig.AVRO_USE_LOGICAL_TYPE_CONVERTERS_CONFIG, true)
                .as(AloKafkaReceiver::create);
    }

    private static void runOn(ExecutorService executorService, Runnable task, Consumer<ExecutorService> onCompleted) {
        executorService.execute(() -> {
            try {
                task.run();
            } finally {
                onCompleted.accept(executorService);
            }
        });
    }
}
