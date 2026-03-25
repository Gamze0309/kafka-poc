package org.example.orderupdate.producer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.example.orderupdate.Topics;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares Kafka topics this app expects to use.
 *
 * How this fits Spring:
 *
 * Spring Boot creates a KafkaAdmin bean. When the application context starts, that admin looks at
 * every NewTopic bean below and asks the cluster to create matching topics if they are missing. If
 * the broker is not reachable and spring.kafka.admin.fail-fast=true, startup fails so you notice
 * immediately.
 *
 * Kafka vocabulary (quick reference):
 *
 * Broker — A Kafka server process that stores data and serves clients. Your docker-compose runs one
 * broker; production clusters run many for capacity and fault tolerance.
 *
 * Topic — A named stream of messages (like a table name, not a queue). Producers append to the
 * topic; consumers read from it. Many apps can publish and subscribe to the same topic.
 *
 * Partition — A topic is split into one or more partitions. Each partition is an ordered,
 * append-only log. Messages inside one partition keep their order. Across different partitions
 * there is no global ordering. More partitions allow more parallel consumers (each partition can
 * be consumed by at most one consumer in the same consumer group at a time).
 *
 * Message key — An optional key sent with each record. The default partitioner hashes the key and
 * picks a partition so that the same key always goes to the same partition. That is how you get
 * in-order updates per orderId while still using multiple partitions.
 *
 * Offset — A per-partition sequence number (0, 1, 2, …) identifying a message’s position in that
 * partition. Consumers commit offsets to remember where they left off.
 *
 * Replica / replication factor — Each partition can be copied to several brokers for safety. The
 * replication factor is how many copies exist. With one Docker broker you must use replicas(1);
 * asking for more replicas than brokers is invalid. In production, replication factor 3 on a
 * multi-broker cluster is common so a broker loss does not lose data.
 *
 * Leader vs follower — For each partition, one replica is the leader (handles reads/writes);
 * others are followers that replicate the log. Not something you configure in this demo, but you
 * will see the terms in Kafka docs and tooling.
 */
@Configuration
public class KafkaTopicConfig {

  /**
   * Topic definition passed to the broker: three partitions and replication factor 1 (required when
   * you only have one broker).
   */
  @Bean
  NewTopic ordersUpdatesTopic() {
    return TopicBuilder.name(Topics.ORDERS_UPDATES).partitions(3).replicas(1).build();
  }
}
