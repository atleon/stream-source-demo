package io.atleon.demo.server.stream;

import io.atleon.core.DefaultAloSenderResultSubscriber;
import io.atleon.demo.avro.LlmResponse;
import io.atleon.demo.avro.UserPrompt;
import io.atleon.demo.server.service.DemoData;
import io.atleon.demo.server.util.ReactorAdapter;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.spring.AutoConfigureStream;
import io.atleon.spring.SpringAloStream;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Profile;
import reactor.core.Disposable;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;

@AutoConfigureStream
@Profile("hybrid")
public class HybridLlmStream extends SpringAloStream {

    private static final Logger LOGGER = LoggerFactory.getLogger(HybridLlmStream.class);

    private final Map<String, Object> kafkaProperties;

    private final String userPromptTopic;

    private final String llmResponseTopic;

    @SuppressWarnings("unchecked") // Spring looks up the named Map bean by its raw class
    public HybridLlmStream(ApplicationContext context) {
        super(context);
        this.kafkaProperties = context.getBean("kafkaProperties", Map.class);
        this.userPromptTopic = getRequiredProperty("kafka.topics.user.prompt");
        this.llmResponseTopic = getRequiredProperty("kafka.topics.llm.response");
    }

    @Override
    protected Disposable startDisposable() {
        var concurrency = getStreamProperty("concurrency", Integer.class).orElse(1);
        var batchSize = getStreamProperty("batch.size", Integer.class).orElse(1);
        var batchDuration = getStreamProperty("batch.duration", Duration.class).orElse(Duration.ofMillis(100));
        var scheduler = newVirtualThreadScheduler(name());
        var sender = buildKafkaSender();

        return buildKafkaReceiver()
                .receiveAloRecords(userPromptTopic)
                .groupByWithAutoComplete(ConsumerRecord::key, concurrency)
                .innerBufferTimeout(batchSize, batchDuration, true)
                .innerConcatMap(ReactorAdapter.publishing(1, scheduler, this::process))
                .flatMapAlo(sender::sendAloRecords)
                .resubscribeOnError(name())
                .doAllFinally(__ -> scheduler.dispose(), sender::close)
                .subscribeWith(new DefaultAloSenderResultSubscriber<>());
    }

    private void process(
            List<ConsumerRecord<String, UserPrompt>> consumerRecords, Sink<ProducerRecord<String, LlmResponse>> sink) {
        try {
            var userPrompts =
                    consumerRecords.stream().map(ConsumerRecord::value).toList();
            for (var llmResponse : DemoData.llmResponses(userPrompts)) {
                sink.send(new ProducerRecord<>(llmResponseTopic, llmResponse.getUserId(), llmResponse));
                LOGGER.info("Produced LLM response: {}", llmResponse);
            }
            sink.complete();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            sink.completeExceptionally(new CompletionException("Processing interrupted", error));
        } catch (Throwable error) {
            sink.completeExceptionally(error);
        }
    }

    private AloKafkaSender<String, LlmResponse> buildKafkaSender() {
        return KafkaConfigSource.useClientIdAsName()
                .withAll(kafkaProperties)
                .with(ProducerConfig.CLIENT_ID_CONFIG, name())
                .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class)
                .as(AloKafkaSender::create);
    }

    private AloKafkaReceiver<String, UserPrompt> buildKafkaReceiver() {
        var consumerGroup = getStreamProperty("group.id", String.class).orElseThrow();
        return KafkaConfigSource.useClientIdAsName()
                .withAll(kafkaProperties)
                .with(ConsumerConfig.CLIENT_ID_CONFIG, name())
                .with(ConsumerConfig.GROUP_ID_CONFIG, consumerGroup)
                .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                .with(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
                .with(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class)
                .with(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true)
                .with(KafkaAvroDeserializerConfig.AVRO_USE_LOGICAL_TYPE_CONVERTERS_CONFIG, true)
                .as(AloKafkaReceiver::create);
    }
}
