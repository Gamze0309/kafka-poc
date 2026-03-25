package org.example.orderupdate.payment;

import java.util.concurrent.ThreadLocalRandom;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.orderupdate.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Second step in the pipeline: charge / simulate payment after inventory approved the order. */
@Component
public class PaymentListener {

  private static final Logger log = LoggerFactory.getLogger(PaymentListener.class);

  @KafkaListener(
      topics = Topics.PAYMENTS_REQUESTED,
      groupId = "${spring.kafka.consumer.group-id}",
      id = "paymentListener")
  public void onMessage(ConsumerRecord<String, String> record) {
    log.info(
        "Payment: received topic={} key={} partition={} offset={} value={}",
        record.topic(),
        record.key(),
        record.partition(),
        record.offset(),
        record.value());

    int sleepMs = 100 + ThreadLocalRandom.current().nextInt(400);
    try {
      Thread.sleep(sleepMs);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      log.warn("Payment: interrupted during simulated gateway sleep");
      return;
    }

    boolean charged = ThreadLocalRandom.current().nextBoolean();
    if (charged) {
      log.info("Payment: charged OK (simulated) key={} after {}ms", record.key(), sleepMs);
    } else {
      log.warn("Payment: declined (simulated) key={} after {}ms", record.key(), sleepMs);
    }
  }
}
