package io.atleon.demo.server;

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
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.support.TestPropertySourceUtils;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
@ContextConfiguration(initializers = IntegrationTest.Initializer.class)
abstract class IntegrationTest {

    @Autowired
    @Qualifier("kafkaProperties")
    private Map<String, Object> kafkaProperties;

    @Value("${kafka.topics.user.prompt}")
    private String userPromptTopic;

    @Value("${kafka.topics.llm.response}")
    private String llmResponseTopic;

    private AloKafkaSender<String, UserPrompt> userPromptSender;

    @BeforeEach
    public void setup() {
        this.userPromptSender = KafkaConfigSource.useClientIdAsName()
                .withAll(kafkaProperties)
                .with(ProducerConfig.CLIENT_ID_CONFIG, "integration-test")
                .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class)
                .as(AloKafkaSender::create);
    }

    @AfterEach
    public void teardown() {
        userPromptSender.close();
    }

    @Test
    public void produceUserPrompt_givenDemoUserPrompt_expectsDemoLlmResponse() throws Exception {
        var userPrompt = DemoData.userPrompt(1);
        var userPromptRecord = new ProducerRecord<>(userPromptTopic, userPrompt.getUserId(), userPrompt);

        var sink = AloSinks.sendItemized(1, userPromptSender.sendAloValues(userPromptTopic, UserPrompt::getUserId));
        sink.send(userPrompt);
        sink.complete();

        try (var source = ReactorAdapter.toSource(buildLlmResponseReceiver().receiveAloRecords(llmResponseTopic))) {
            assertTrue(source.receiveNext());
            var llmResponseRecord = source.next();

            Alo.acknowledge(llmResponseRecord);
            var llmResponseKey = llmResponseRecord.get().key();
            var llmResponse = llmResponseRecord.get().value();

            assertEquals(userPromptRecord.key(), llmResponseKey);
            assertEquals(userPromptRecord.value().getUserId(), llmResponse.getUserId());
            assertFalse(llmResponse.getResponseText().isBlank());
        }
    }

    private AloKafkaReceiver<String, LlmResponse> buildLlmResponseReceiver() {
        return KafkaConfigSource.useClientIdAsName()
                .withAll(kafkaProperties)
                .with(ConsumerConfig.CLIENT_ID_CONFIG, "integration-test")
                .with(ConsumerConfig.GROUP_ID_CONFIG, "integration-test")
                .with(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                .with(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
                .with(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class)
                .with(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true)
                .with(KafkaAvroDeserializerConfig.AVRO_USE_LOGICAL_TYPE_CONVERTERS_CONFIG, true)
                .as(AloKafkaReceiver::create);
    }

    public static class Initializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

        @Override
        public void initialize(ConfigurableApplicationContext applicationContext) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(
                    applicationContext, "task.user.prompt.generation.enabled=false", "task.lag.logging.enabled=false");
        }
    }
}
