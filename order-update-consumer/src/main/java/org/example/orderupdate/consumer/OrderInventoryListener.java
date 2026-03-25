package org.example.orderupdate.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.orderupdate.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Consumes order updates, simulates an inventory DB check (sleep + random), and only then publishes
 * to payments.requested for the payment service.
 */
@Component
public class OrderInventoryListener {

  private static final Logger log = LoggerFactory.getLogger(OrderInventoryListener.class);

  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper = new ObjectMapper();

  public OrderInventoryListener(KafkaTemplate<String, String> kafkaTemplate) {
    this.kafkaTemplate = kafkaTemplate;
  }

  @KafkaListener(
      topics = Topics.ORDERS_UPDATES,
      groupId = "${spring.kafka.consumer.group-id}",
      id = "orderUpdatesListener")
  public void onMessage(ConsumerRecord<String, String> record) {
    log.info(
        "Inventory: received order update topic={} key={} partition={} offset={} value={}",
        record.topic(),
        record.key(),
        record.partition(),
        record.offset(),
        record.value());

    int sleepMs = 300 + ThreadLocalRandom.current().nextInt(700);
    try {
      Thread.sleep(sleepMs);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      log.warn("Inventory: interrupted during simulated DB sleep");
      return;
    }

    boolean inStock = ThreadLocalRandom.current().nextBoolean();
    String orderId = record.key() != null ? record.key() : "unknown";
    if (!inStock) {
      log.warn("Inventory: insufficient stock after {}ms sleep — orderId={}", sleepMs, orderId);
      return;
    }

    log.info("Inventory: OK after {}ms sleep — orderId={}, publishing to {}", sleepMs, orderId, Topics.PAYMENTS_REQUESTED);

    try {
      OrderUpdatePayload incoming = objectMapper.readValue(record.value(), OrderUpdatePayload.class);
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("orderId", incoming.orderId() != null ? incoming.orderId() : orderId);
      out.put("seq", incoming.seq());
      out.put("event", incoming.event());
      out.put("originalOccurredAt", incoming.occurredAt());
      out.put("inventoryCheckedAt", Instant.now().toString());
      String json = objectMapper.writeValueAsString(out);
      String key = incoming.orderId() != null ? incoming.orderId() : orderId;
      kafkaTemplate
          .send(Topics.PAYMENTS_REQUESTED, key, json)
          .whenComplete(
              (result, error) -> {
                if (error != null) {
                  log.error("Inventory: failed to publish payment request key={}", key, error);
                  return;
                }
                var meta = result.getRecordMetadata();
                log.info(
                    "Inventory: published topic={} key={} partition={} offset={}",
                    meta.topic(),
                    key,
                    meta.partition(),
                    meta.offset());
              });
    } catch (JsonProcessingException e) {
      log.error("Inventory: invalid JSON, cannot forward to payment topic value={}", record.value(), e);
    }
  }
}
