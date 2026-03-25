package org.example.orderupdate.producer.web;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.example.orderupdate.producer.service.OrderUpdatePublisher;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/orders")
public class OrderUpdateController {

  private final OrderUpdatePublisher publisher;

  public OrderUpdateController(OrderUpdatePublisher publisher) {
    this.publisher = publisher;
  }

  /**
   * Publishes one keyed message: Kafka key = path orderId, value = JSON with seq, event, timestamp.
   */
  @PostMapping("/{orderId}/updates")
  @ResponseStatus(HttpStatus.ACCEPTED)
  public void publishUpdate(@PathVariable String orderId, @RequestBody OrderUpdateRequest body)
      throws JsonProcessingException {
    publisher.publish(orderId, body);
  }
}
