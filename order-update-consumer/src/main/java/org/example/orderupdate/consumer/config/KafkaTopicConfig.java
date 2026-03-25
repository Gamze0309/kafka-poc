package org.example.orderupdate.consumer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.example.orderupdate.Topics;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

  @Bean
  NewTopic paymentsRequestedTopic() {
    return TopicBuilder.name(Topics.PAYMENTS_REQUESTED).partitions(3).replicas(1).build();
  }
}
