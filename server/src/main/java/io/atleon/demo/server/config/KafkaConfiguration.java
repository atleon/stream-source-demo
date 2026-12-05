package io.atleon.demo.server.config;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import org.apache.kafka.clients.CommonClientConfigs;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.util.Map;

@Configuration(proxyBeanMethods = false)
public class KafkaConfiguration {

    @Bean
    public EmbeddedKafkaBroker embeddedKafkaBroker(
            @Value("${kafka.topics.user.prompt}") String userPromptTopic,
            @Value("${kafka.topics.llm.response}") String llmResponseTopic) {
        return new EmbeddedKafkaKraftBroker(1, 1, userPromptTopic, llmResponseTopic);
    }

    @Bean
    public Map<String, Object> kafkaProperties(EmbeddedKafkaBroker broker) {
        return Map.ofEntries(
                Map.entry(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()),
                Map.entry(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "mock://demo"));
    }
}
