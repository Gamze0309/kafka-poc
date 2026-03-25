package org.example.orderupdate.payment;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"payments.requested"})
class PaymentApplicationTests {

  @Test
  void contextLoads() {}
}
