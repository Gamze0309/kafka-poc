package org.example.orderupdate.consumer;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"orders.updates", "payments.requested"})
class ConsumerApplicationTests {

  @Test
  void contextLoads() {}
}
