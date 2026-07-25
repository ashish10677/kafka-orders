# Design & Operations

Architecture, serialization model, and operational reference for the `orders-avro`
pipeline: a Go service that publishes Avro-encoded `Order` events to Kafka, with schemas
managed by the Confluent Schema Registry.

---

## 1. System overview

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

Kafka stores records in an append-only, per-partition log. Records are retained
independently of consumption (default 7 days), so multiple consumers can read the same
offsets without interfering with one another. The Schema Registry holds the Avro schema for
each subject and assigns it a global id that travels with every message.

## 2. Message format

Messages use the Confluent Avro wire format — a 5-byte header ahead of the Avro payload:

```
┌────────┬───────────────────┬─────────────────────────┐
│ 1 byte │      4 bytes      │      N bytes            │
│  0x00  │  schema id (BE)   │   Avro-encoded payload  │
│ magic  │  big-endian int32 │   (values, no names)    │
└────────┴───────────────────┴─────────────────────────┘
```

- **Magic byte** (`0x00`) marks the wire format version.
- **Schema id** identifies the registered schema needed to decode the payload.
- **Payload** is compact Avro binary — values are stored in schema order, without field
  names, which is why the schema is required to decode a message.

## 3. Serialization: schema-from-code

The Go type is the single source of truth. The `avrov2` serializer reflects the `Order`
struct into an Avro schema, registers it under the `orders-value` subject, and caches the
assigned id.

```go
type Order struct {
    Id       string  `avro:"id"`
    Item     string  `avro:"item"`
    Quantity int     `avro:"quantity"`
    Price    float32 `avro:"price"`
}
```

Registered `orders-value` (v1):

```json
{"type":"record","name":"Order","fields":[
  {"name":"id","type":"string"},
  {"name":"item","type":"string"},
  {"name":"quantity","type":"int"},
  {"name":"price","type":"float"}]}
```

**Constraints imposed by reflection-based serialization:**

- Struct fields must be **exported**; unexported fields are invisible to the encoder.
- Field names are pinned with `avro:"name"` tags (tag syntax is strict — `key:"value"`
  with no space after the colon).
- `Serialize` takes a **pointer** to the value.
- Type mapping: Go `int` → Avro `int`, `float32` → `float`, `float64` → `double`,
  `string` → `string`.

The serializer uses `hamba/avro` internally and names the record after the Go type with an
empty namespace, so the derived schema differs from `schemas/order.avsc` (which is retained
as reference documentation).

## 4. Producer design

A single `Serialize` call derives and registers the schema, resolves the schema id, writes
the wire header, and Avro-encodes the value. The encoded payload is then published to
`orders`.

**Delivery guarantees.** The producer runs with `acks=all` and inspects the delivery report
(`TopicPartition.Error`) to confirm each write succeeded.

**Delivery-report handling — two models:**

- *Per-message channel* — a delivery channel is passed to each `Produce` call and awaited.
  Simple, but effectively synchronous, which limits throughput.
- *Events channel* — `Produce` is called with a `nil` channel and a background goroutine
  ranges over `producer.Events()`, handling `*kafka.Message` delivery reports and
  `kafka.Error` events. Decouples producing from confirmation; preferred for throughput.

**Duplicate handling.** Kafka's default consumer semantics are at-least-once. Two
complementary defenses apply:

- `enable.idempotence=true` (with `acks=all`) prevents duplicate writes caused by producer
  retries within a session.
- Consumer-side deduplication keyed on a business id (`order.id`) provides the authoritative
  "process once" guarantee, covering redelivery and application-level duplicates that
  producer idempotence cannot.

## 5. Networking

The broker advertises two listeners:

- `kafka:9092` — for clients on the Compose network (other containers, Kafka UI).
- `localhost:29092` — for host processes (the Go producer/consumer).

Clients must connect using the address that matches their network location; a client that
bootstraps against one listener but receives the other's advertised address will fail to
reconnect. Kafka UI runs on the Compose network and therefore uses `kafka:9092`.

## 6. Operations

CLI tools ship inside the containers; invoke them via `docker exec`.

**Topic offsets (message counts):**
```bash
docker exec kafka-kafka-1 kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 --topic orders
# orders:0:7  → partition 0, 7 messages
```

**Consume with Avro decoding** (tool lives in the schema-registry container):
```bash
docker exec kafka-schema-registry-1 kafka-avro-console-consumer \
  --bootstrap-server kafka:9092 --topic orders \
  --from-beginning --timeout-ms 10000 \
  --property schema.registry.url=http://localhost:8081
```

**Consume raw bytes** (no schema resolution):
```bash
docker exec kafka-kafka-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic orders \
  --from-beginning --timeout-ms 10000
```

**Schema Registry HTTP API:**
```bash
curl -s http://localhost:8081/subjects
curl -s http://localhost:8081/subjects/orders-value/versions/1
```

`--from-beginning` reads from offset 0 (otherwise only new records are shown);
`--timeout-ms` causes the consumer to exit after an idle period rather than blocking
indefinitely.

## 7. Troubleshooting

| Symptom | Cause | Resolution |
|---------|-------|------------|
| `undefined: kafka.NewProducer` at build / in editor | `CGO_ENABLED=0`; `confluent-kafka-go` is a cgo wrapper around librdkafka, so its source files are excluded | Build with `CGO_ENABLED=1` (an exported shell variable takes precedence over `go env -w`) |
| Kafka container exits with `NodeExistsException` on broker registration | Stale Zookeeper state reused across runs | Recreate the stack: `docker compose down && docker compose up -d` |
| `record Order is missing required field "…"` | Malformed struct tag (`avro: "id"` with a space) or unexported field | Use `avro:"id"` and exported fields |
| `Serialize` rejects the value | A pointer is required | Pass `&order` |
| Kafka UI can't reach the broker | Container not on the Compose network / wrong advertised address | Run Kafka UI on the Compose network and bootstrap against `kafka:9092` |

## 8. Future work

- Consumer with `avrov2` deserialization, consumer groups, and offset management.
- Idempotent consumer processing keyed on `order.id`.
- Schema evolution with registry compatibility enforcement (e.g. `price` `float` → `double`
  registers a new version).
- Persistent volumes (`/var/lib/kafka/data`, `/var/lib/zookeeper/{data,log}`) for durable
  topics and schemas across restarts.
