package org.example.orderupdate.producer;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"orders.updates"})
class ProducerApplicationTests {

  @Test
  void contextLoads() {}
}
