package com.orderflow.order.config;

import com.orderflow.events.SagaTopic;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Arrays;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public KafkaAdmin.NewTopics sagaTopics() {
        return new KafkaAdmin.NewTopics(Arrays.stream(SagaTopic.values())
                .map(topic -> TopicBuilder.name(topic.topic).partitions(3).replicas(1).build())
                .toArray(NewTopic[]::new));
    }
}