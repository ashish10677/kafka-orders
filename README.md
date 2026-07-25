# orders-avro

An event-driven order pipeline in Go, using **Apache Kafka** with **Avro** serialization
backed by the **Confluent Schema Registry**. Orders are produced as strongly-typed,
schema-versioned events on the `orders` topic and decoded on the wire via the Confluent
Avro format.

The project favors a **schema-from-code** approach: the Go type is the single source of
truth, and the Avro schema is derived and registered automatically at produce time.

---

## Architecture

```
 ┌────────────┐   Avro bytes    ┌─────────────┐   Avro bytes   ┌────────────┐
 │  Producer  │ ───────────────▶│    Kafka    │───────────────▶│  Consumer  │
 │   (Go)     │  topic: orders  │   broker    │  topic: orders │   (Go)     │
 └─────┬──────┘                 └─────────────┘                └──────┬─────┘
       │        register / fetch schema by id                        │
       │              ┌──────────────────────┐                       │
       └─────────────▶│   Schema Registry    │◀──────────────────────┘
                      │  subject: orders-value│
                      └──────────────────────┘
```

Each message carries the 5-byte Confluent wire header (`magic byte` + `schema id`)
ahead of the Avro payload, so any consumer can resolve the exact schema used to encode it.

## Stack

| Component | Purpose |
|-----------|---------|
| Go 1.24 | Producer / consumer services |
| Apache Kafka (Confluent 7.5) | Event log |
| Confluent Schema Registry | Avro schema storage & compatibility |
| `confluent-kafka-go/v2` | Kafka client + Avro serdes (`serde/avrov2`) |
| Kafka UI | Cluster & topic inspection |
| Docker Compose | Local infrastructure |

## Getting started

**Prerequisites:** Docker, Go 1.24+, and a C toolchain (`confluent-kafka-go` uses cgo, so
build with `CGO_ENABLED=1`).

```bash
# 1. Bring up Kafka, Zookeeper, Schema Registry, and Kafka UI
docker compose up -d

# 2. Produce an order
go run ./kafka_producer
```

The producer connects to the host listener on `localhost:29092`, derives and registers the
`Order` schema, then publishes an Avro-encoded event to `orders`.

**Endpoints**

| Service | URL |
|---------|-----|
| Kafka (host listener) | `localhost:29092` |
| Schema Registry | http://localhost:8081 |
| Kafka UI | http://localhost:8080 |

## Project layout

```
.
├── docker-compose.yml     # Kafka, Zookeeper, Schema Registry, Kafka UI
├── schemas/
│   └── order.avsc         # Reference Avro schema for the Order record
├── kafka_producer/
│   ├── main.go            # Producer: serialize + publish with delivery reports
│   └── model.go           # Order type (source of truth for the schema)
└── docs/
    └── LEARNING-NOTES.md  # Implementation notes & design decisions
```

## Design notes

- **Schema-from-code.** The `Order` Go struct is the authority; `avrov2` reflects it into an
  Avro schema, auto-registers it under the `orders-value` subject, and caches the assigned
  schema id. Field names are pinned with `avro:"…"` struct tags.
- **Dual Kafka listeners.** The broker advertises `kafka:9092` for in-network clients and
  `localhost:29092` for host processes, so Go code on the host and containers on the compose
  network both connect cleanly.
- **Delivery guarantees.** The producer publishes with `acks=all` and inspects delivery
  reports (`TopicPartition.Error`) to confirm each write.

## Roadmap

- [x] Local infrastructure (Kafka + Schema Registry + Kafka UI via Compose)
- [x] Avro `Order` schema
- [x] Avro producer with Schema Registry integration
- [ ] Consumer with `avrov2` deserialization, consumer groups, and offset management
- [ ] Idempotent processing (producer idempotence + consumer-side dedup on `order.id`)
- [ ] Schema evolution with compatibility checks
- [ ] Persistent volumes for durable topics & schemas
