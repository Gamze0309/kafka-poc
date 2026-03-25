package org.example.orderupdate.producer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.example.orderupdate.Topics;
import org.example.orderupdate.producer.web.OrderUpdateRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Sends order updates to Kafka. The Kafka record key is orderId so all events for the same order
 * land in the same partition and keep their order relative to that order.
 */
@Service
public class OrderUpdatePublisher {

  private static final Logger log = LoggerFactory.getLogger(OrderUpdatePublisher.class);

  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ObjectMapper objectMapper = new ObjectMapper();

  public OrderUpdatePublisher(KafkaTemplate<String, String> kafkaTemplate) {
    this.kafkaTemplate = kafkaTemplate;
  }

  public void publish(String orderId, OrderUpdateRequest request) throws JsonProcessingException {
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("orderId", orderId);
    payload.put("seq", request.seq());
    payload.put("event", request.event());
    payload.put("occurredAt", Instant.now().toString());
    String json = objectMapper.writeValueAsString(payload);
    kafkaTemplate
        .send(Topics.ORDERS_UPDATES, orderId, json)
        .whenComplete(
            (result, error) -> {
              if (error != null) {
                log.error("Producer: failed to send key={} value={}", orderId, json, error);
                return;
              }
              var meta = result.getRecordMetadata();
              log.info(
                  "Producer: sent topic={} key={} partition={} offset={} value={}",
                  meta.topic(),
                  orderId,
                  meta.partition(),
                  meta.offset(),
                  json);
            });
  }
}
