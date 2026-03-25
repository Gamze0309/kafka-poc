# Order update demo (Kafka + Spring Boot)

Three separate Maven apps: **producer** (HTTP → Kafka), **inventory consumer** (order updates → simulated stock check → optional publish), **payment consumer** (payment requests). Kafka can run in Docker while apps use Maven locally, or everything can run in Docker.

## Architecture

```mermaid
flowchart LR
  subgraph host [Your machine]
    Postman[HTTP_client]
  end
  subgraph producer_svc [order-update-producer]
    REST[REST_API]
    KT1[KafkaTemplate]
    REST --> KT1
  end
  subgraph kafka [Kafka broker]
    T1[(orders.updates)]
    T2[(payments.requested)]
  end
  subgraph inv_svc [order-update-consumer]
    Inv[Inventory_listener]
    KT2[KafkaTemplate]
    Inv --> KT2
  end
  subgraph pay_svc [order-update-payment]
    Pay[payment_listener]
  end
  Postman -->|POST_json| REST
  KT1 -->|key_orderId| T1
  T1 --> Inv
  KT2 -->|key_orderId| T2
  T2 --> Pay
```

1. **Producer** — `POST /api/orders/{orderId}/updates` → topic **`orders.updates`**, key = `orderId`. Creates the order topic at startup (`NewTopic`).
2. **Inventory service** (`order-update-consumer`) — consumes **`orders.updates`**, sleeps 300–999 ms (simulated DB), then **random pass/fail**. On pass, publishes JSON to **`payments.requested`** (same key). Creates `payments.requested` at startup (idempotent if payment app already did).
3. **Payment service** (`order-update-payment`) — consumes **`payments.requested`**, short sleep, random **charged / declined** log. Also declares `payments.requested` so startup order does not matter.

**Listeners:** host apps use **`localhost:9092`**; Docker apps use **`broker:19092`** on network `order-update-kafka-net`.

**Topic names** are duplicated in each project’s `Topics` class where needed — keep strings in sync.

---

## Prerequisites

- Docker (for Kafka or full stack)
- JDK 21 + `./mvnw` in each project folder

---

## Option A — Kafka in Docker, Spring apps with local Maven

### 1. Start Kafka

```bash
cd md
docker compose -f docker-compose.kafka.yml up -d
```

### 2. Run three apps (three terminals)

```bash
cd md/order-update-payment && ./mvnw spring-boot:run
```

```bash
cd md/order-update-consumer && ./mvnw spring-boot:run
```

```bash
cd md/order-update-producer && ./mvnw spring-boot:run
```

Start **payment** and **inventory** before or with **producer**; all use `localhost:9092`.

### 3. Send a test event

```bash
curl -X POST http://localhost:8080/api/orders/order-1/updates \
  -H "Content-Type: application/json" \
  -d '{"seq":1,"event":"STATUS_CHANGED"}'
```

Watch logs: **producer** (sent) → **inventory** (received → sleep → OK or insufficient) → if OK, **payment** (received → charged/declined). Roughly half of requests stop at inventory; half reach payment; payment then randomly logs charged or declined.

---

## Option B — Everything with Docker

```bash
cd md
docker compose -f docker-compose.kafka.yml up -d
# wait a few seconds
docker compose up --build
```

- API: **http://localhost:8080**
- Logs: `docker compose logs -f order-update-consumer` and `docker compose logs -f order-update-payment`

Stop apps: `docker compose down`. Stop Kafka: `docker compose -f docker-compose.kafka.yml down`.

---

## Project layout

| Path | Role |
|------|------|
| [`docker-compose.kafka.yml`](docker-compose.kafka.yml) | Broker + `order-update-kafka-net` |
| [`docker-compose.yml`](docker-compose.yml) | All three Spring images |
| [`order-update-producer/`](order-update-producer) | REST, `orders.updates` |
| [`order-update-consumer/`](order-update-consumer) | Inventory simulation, `payments.requested` |
| [`order-update-payment/`](order-update-payment) | Payment simulation |

---

## Troubleshooting

- **Nothing reaches payment**: expected when inventory random check fails — resend curl until inventory logs `OK`.
- **Broker / bootstrap**: same as before; ensure Kafka compose ran first for Docker apps.
- **Port 8080 in use**: change `server.port` in the producer `application.properties`.
