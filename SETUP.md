# Kafka guide

A practical guide to Apache Kafka through this project: the core ideas, what this
playground actually runs, how it is configured, how to trace every message, and the
features worth exploring next.

Every command here was run against the stack in this repo (Kafka 3.9.0, KRaft mode).

- [1. Kafka in ten ideas](#1-kafka-in-ten-ideas)
- [2. What this project runs](#2-what-this-project-runs)
- [3. Setup from scratch](#3-setup-from-scratch)
- [4. Configuration](#4-configuration)
- [5. Command cheat sheet](#5-command-cheat-sheet)
- [6. Tracing this project](#6-tracing-this-project)
- [7. Delivery guarantees and idempotency](#7-delivery-guarantees-and-idempotency)
- [8. Features to explore next](#8-features-to-explore-next)
- [9. Experiments](#9-experiments)
- [10. Troubleshooting](#10-troubleshooting)

---

## 1. Kafka in ten ideas

| Idea | What it means |
|---|---|
| **Broker** | A Kafka server. It stores messages on disk and serves producers and consumers. Production clusters run 3+; we run 1. |
| **Topic** | A named, append-only log of messages (`bookings`, `payments`). Messages are **not removed when read**; they expire by time/size (retention) or by key (compaction). |
| **Partition** | A topic is split into partitions, each an ordered log on one broker. Partitions are the unit of **parallelism** and of **ordering**: order is guaranteed only *within* a partition. |
| **Offset** | The position of a message inside a partition (0, 1, 2…). Consumers track "how far did I read" as an offset. |
| **Message (record)** | `key` + `value` + `headers` + `timestamp`. Values are just bytes; we use JSON. |
| **Key** | Decides the partition (`hash(key) % partitions`). Same key ⇒ same partition ⇒ ordered. We key by `booking_id`. |
| **Producer** | Writes records. Chooses `acks` (how many replicas must confirm), batching, compression, idempotence. |
| **Consumer group** | Consumers sharing a `group.id`. Each partition is read by **one** member of the group; **every group** gets **every** message. This is how one event fans out to many services. |
| **Committed offset** | Per group and partition, stored in Kafka itself (`__consumer_offsets`). After a restart the group resumes from there. |
| **KRaft** | Kafka's built-in metadata quorum (controllers). It replaced ZooKeeper; Kafka 4.0 has no ZooKeeper at all. Our single node is both `broker` and `controller`. |

Two consequences that surprise newcomers:

1. **Kafka is a log, not a queue.** Reading does not delete. Any group can re-read history by
   moving its offset (see [replay](#replay-history-into-a-service)).
2. **Kafka does not know your schema.** It moves bytes. Contracts between services (our JSON
   envelope) are your responsibility (see [Schema Registry](#8-features-to-explore-next)).

---

## 2. What this project runs

### Topology

```mermaid
flowchart LR
    subgraph broker [kafka: apache/kafka 3.9.0, KRaft broker+controller, node 1]
        tb[["bookings (1 partition, RF 1)"]]
        tp[["payments (1 partition, RF 1)"]]
        co[["__consumer_offsets"]]
    end
    booking -- produce --> tb
    payment -- produce --> tp
    tb -- "group: payment" --> payment
    tb -- "group: catalog" --> catalog
    tb -- "group: notification" --> notification
    tp -- "group: booking" --> booking
    tp -- "group: notification" --> notification
```

| Topic | Partitions | Replication | Key | Producers | Consumer groups |
|---|---|---|---|---|---|
| `bookings` | 1 | 1 | `booking_id` | booking | `payment`, `catalog`, `notification` |
| `payments` | 1 | 1 | `booking_id` | payment | `booking`, `notification` |

Event types: `booking.requested`, `booking.confirmed`, `booking.cancelled` (on `bookings`),
`payment.succeeded`, `payment.failed` (on `payments`). The full flow, step by step, is in
[README.md](README.md#event-flow) and [docs/flow.html](docs/flow.html).

### Message format

```text
key:     "1"                                   ← booking_id, as a string
value:   {
           "id": "af545f41-ada3-...",          ← unique event id (idempotency key)
           "type": "booking.requested",        ← what happened
           "source": "booking",                ← who produced it
           "time": "2026-12-08T09:10:40+00:00",
           "data": { "booking_id": 1, "amount": "178.00", ... }
         }
headers: none
```

### The client code

All Kafka access is in **[`shared/events.py`](shared/events.py)** using
[confluent-kafka](https://github.com/confluentinc/confluent-kafka-python) (librdkafka):

| Function | What it does |
|---|---|
| `publish(topic, type, data, key)` | Wraps `data` in the envelope, `produce()`, then `flush()` (waits for the broker ack, simple but slow, fine here). |
| `ensure_topics()` | Creates `bookings` and `payments` with the AdminClient if they don't exist. |
| `consume(topics, handler)` | Retries until Kafka is up, joins group `group.id = SERVICE_NAME`, polls forever, calls `handler(event)`. On SIGTERM it leaves the loop and `close()`s, which commits offsets and **leaves the group immediately**. |

Each service has its handler in `services/<name>/<name>/management/commands/consume.py`
and runs it as `python manage.py consume`, a second process next to the web server
(see [`entrypoint.sh`](entrypoint.sh)).

### Effective client settings

| Setting | Value here | Default | Meaning |
|---|---|---|---|
| `bootstrap.servers` | `kafka:9092` (in Docker/K8s), `localhost:29092` (host) | n/a | Where to start; the broker then tells clients its *advertised* address. |
| `group.id` | service name | n/a | One group per service ⇒ every service sees every message. |
| `auto.offset.reset` | `earliest` | `latest` | What a **new** group (no committed offset) reads: everything from the start. |
| `enable.auto.commit` | `true` (default) | `true` | Offsets committed in the background every 5 s (`auto.commit.interval.ms`). |
| `session.timeout.ms` | 45000 (default) | 45000 | A member that stops heart-beating is removed from its group after this. |
| producer `acks` | `all` (librdkafka default) | `all` | Wait for all in-sync replicas (here: the only one). |
| producer `enable.idempotence` | `false` (default) | `false` | Not needed with `flush()` after every message; see [§7](#7-delivery-guarantees-and-idempotency). |

### Broker settings

From [`docker-compose.yml`](docker-compose.yml) / [`k8s/kafka.yaml`](k8s/kafka.yaml):

| Env var | Value | Why |
|---|---|---|
| `KAFKA_NODE_ID` | `1` | Unique id of this node. |
| `KAFKA_PROCESS_ROLES` | `broker,controller` | Single node does both (combined mode). Production separates them. |
| `KAFKA_LISTENERS` | `PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:29092` | Sockets the broker opens. |
| `KAFKA_ADVERTISED_LISTENERS` | `PLAINTEXT://kafka:9092,EXTERNAL://localhost:29092` | Addresses **returned to clients**. Containers use `kafka:9092`, your Mac uses `localhost:29092`. |
| `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` | all `PLAINTEXT` | No TLS/SASL in the playground. |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@localhost:9093` | The KRaft quorum: just us. |
| `KAFKA_CONTROLLER_LISTENER_NAMES` / `KAFKA_INTER_BROKER_LISTENER_NAME` | `CONTROLLER` / `PLAINTEXT` | Which listener is for what. |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` etc. | `1` | Internal topics default to RF 3, impossible with one broker. |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `0` | Don't wait 3 s before the first rebalance (faster boot). |

Everything else is Kafka's default: `auto.create.topics.enable=true`, `num.partitions=1`,
`log.retention.hours=168` (7 days), data in `/tmp/kafka-logs` **inside the container, with no
volume**, so `docker compose down` erases all topics.

### Why the listeners matter

```text
 your Mac ──localhost:29092──▶ [EXTERNAL listener] ─┐
                                                    ├─ kafka broker
 booking  ──kafka:9092───────▶ [PLAINTEXT listener]─┘
```

A client connects to the bootstrap address, receives the **advertised** address, and
reconnects there. If the advertised address isn't reachable from the client, it connects once
and then fails. That's the #1 Kafka-in-Docker problem, and the reason for two listeners.

### Lifetimes: what survives what

| Action | Service SQLite | Kafka topics & offsets |
|---|---|---|
| `docker compose restart booking` | kept (same container) | kept |
| `docker compose up -d --force-recreate booking` / rebuild | **wiped** | kept |
| `kubectl delete pod -l app=booking` | **wiped** | kept |
| `docker compose down` (or `down -v`) / `kubectl delete -k k8s/` | **wiped** | **wiped** |

The middle rows are the interesting ones: a service can start with an empty database while
Kafka still remembers where its group stopped reading. Booking ids restart at 1 while old
events with key `1` are still in the topic. That's why idempotency uses the event `id`, not
`booking_id` ([§7](#7-delivery-guarantees-and-idempotency)).

---

## 3. Setup from scratch

### Option A: the whole project (recommended)

```bash
docker compose up -d --build          # Kafka + 4 services
docker compose ps
```

### Option B: just a Kafka broker, to play with

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:3.9.0
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

The image's defaults give a working single-node KRaft broker advertised on `localhost:9092`,
fine for clients on your Mac but not for other containers (see listeners above).

### Option C: Kubernetes (this repo)

```bash
make k8s-up                            # build images + kubectl apply -k k8s/
kubectl -n hotel get pods
```

`k8s/kafka.yaml` is a Deployment + Service with `enableServiceLinks: false`. Without it,
Kubernetes injects `KAFKA_PORT=tcp://...` and similar variables into the pod, and the image
would try to read them as Kafka settings.
For real clusters use an operator such as [Strimzi](https://strimzi.io/) instead of a
hand-written Deployment.

### Talking to Kafka from your Mac

The broker is published on `localhost:29092`:

```bash
python3 -m venv .venv && . .venv/bin/activate && pip install confluent-kafka
python3 - <<'EOF'
from confluent_kafka import Consumer
c = Consumer({"bootstrap.servers": "localhost:29092", "group.id": "my-laptop", "auto.offset.reset": "earliest"})
c.subscribe(["bookings", "payments"])
while True:
    m = c.poll(1.0)
    if m and not m.error():
        print(m.topic(), m.partition(), m.offset(), m.key(), m.value()[:80])
EOF
```

Your laptop is just one more consumer group (`my-laptop`); the services don't notice it.

---

## 4. Configuration

### How settings reach Kafka

The `apache/kafka` image turns every `KAFKA_*` env var into a line in `server.properties`:
strip `KAFKA_`, lowercase, `_` → `.`. Examples:

| Env var | Property |
|---|---|
| `KAFKA_LOG_RETENTION_HOURS=1` | `log.retention.hours=1` |
| `KAFKA_NUM_PARTITIONS=3` | `num.partitions=3` |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` | `auto.create.topics.enable=false` |
| `KAFKA_MESSAGE_MAX_BYTES=5242880` | `message.max.bytes=5242880` |

Add them under `kafka.environment` in `docker-compose.yml` (or `env:` in `k8s/kafka.yaml`)
and recreate Kafka: `docker compose up -d kafka`.

### Three levels of configuration

| Level | Where | Changed with | Example |
|---|---|---|---|
| **Broker** | `server.properties` / env | restart (some are dynamic) | `log.retention.hours`, `num.partitions` |
| **Topic** | stored in the cluster | `kafka-configs.sh --alter`, live | `retention.ms`, `cleanup.policy`, `min.insync.replicas` |
| **Client** | the producer/consumer config dict | code (`shared/events.py`) | `acks`, `group.id`, `auto.offset.reset` |

A topic setting overrides the broker default for that topic only.

### Settings worth knowing

**Topic / broker**

| Setting | Default | What it controls |
|---|---|---|
| `retention.ms` / `retention.bytes` | 7 days / unlimited | When old segments are deleted. |
| `cleanup.policy` | `delete` | `compact` keeps only the latest value per key (a changelog/table). Keyless messages are then **rejected**. |
| `min.insync.replicas` | 1 | With `acks=all`, how many replicas must have the write. Use 2 with RF 3. |
| `max.message.bytes` | ~1 MB | Largest record batch. |
| `segment.ms` / `segment.bytes` | 7 days / 1 GB | Log segment roll; retention and compaction work per closed segment. |

**Producer** (add to the `Producer({...})` dict in `shared/events.py`)

| Setting | What it controls |
|---|---|
| `acks` | `0` fire-and-forget, `1` leader only, `all` all in-sync replicas. |
| `enable.idempotence` | Broker de-duplicates producer retries; no duplicates or reordering from retries. |
| `linger.ms` / `batch.size` | Wait a little to send bigger batches (throughput vs latency). |
| `compression.type` | `lz4`, `zstd`, `snappy`, `gzip`. |
| `delivery.timeout.ms` | Total time to keep retrying a send. |

**Consumer** (the `Consumer({...})` dict)

| Setting | What it controls |
|---|---|
| `auto.offset.reset` | `earliest` / `latest`, only when the group has no committed offset. |
| `enable.auto.commit` | Commit in the background, or `False` and call `consumer.commit()` yourself after processing. |
| `max.poll.interval.ms` | If `poll()` isn't called within this (slow handler), the member is kicked out of the group. |
| `session.timeout.ms` / `heartbeat.interval.ms` | Failure detection for group members. |
| `partition.assignment.strategy` | `range`, `roundrobin`, `cooperative-sticky` (fewer stop-the-world rebalances). |
| `isolation.level` | `read_committed` to hide aborted transactional writes. |
| `debug` | librdkafka tracing, e.g. `"debug": "consumer,cgrp,topic"`. Very verbose, great for learning. |

### Configuring this project

| You want | Change |
|---|---|
| More partitions | `NewTopic(t, num_partitions=3, ...)` in `ensure_topics()`, or `kafka-topics.sh --alter` (below) |
| Shorter retention | `kafka-configs.sh --alter ... --add-config retention.ms=3600000` |
| Faster failure detection | `"session.timeout.ms": 10000` in the consumer config |
| Manual commits | `"enable.auto.commit": False` and `consumer.commit(msg)` after `handler(event)` |
| See client internals | `"debug": "cgrp"` in the consumer config, then `docker compose logs -f payment` |
| Payment decline threshold / delay | env `PAYMENT_LIMIT`, `PAYMENT_DELAY_SECONDS` on the payment service |

---

## 5. Command cheat sheet

The CLI tools live in `/opt/kafka/bin` inside the Kafka container. A helper saves typing
(works in zsh and bash):

```bash
kbin() { docker compose exec kafka /opt/kafka/bin/"$@"; }
# Kubernetes:  kbin() { kubectl -n hotel exec -i deploy/kafka -- /opt/kafka/bin/"$@"; }
```

Inside the container the broker is `localhost:9092`, so every command below takes
`--bootstrap-server localhost:9092`. Use `docker compose exec -T` when piping input in.

### Cluster

```bash
kbin kafka-topics.sh --version
kbin kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status    # KRaft leader, epoch
kbin kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type brokers --entity-name 1 --all
```

### Topics

```bash
kbin kafka-topics.sh --bootstrap-server localhost:9092 --list
kbin kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic bookings      # partitions, leader, ISR
kbin kafka-topics.sh --bootstrap-server localhost:9092 --create --topic demo \
     --partitions 3 --replication-factor 1 --config retention.ms=3600000
kbin kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic demo --partitions 4  # can only grow!
kbin kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic demo
kbin kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic bookings            # bookings:0:12 = partition 0 has 12 msgs
```

### Topic configuration

```bash
kbin kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name bookings          # overrides only
kbin kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name bookings --all    # everything
kbin kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name demo \
     --add-config retention.ms=600000,cleanup.policy=compact
kbin kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name demo \
     --delete-config retention.ms
```

### Produce

```bash
# one message per line
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic demo <<'EOF'
hello
world
EOF

# with keys ("key:value")
printf 'a:1\nb:2\na:3\n' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic demo --property parse.key=true --property key.separator=:
```

### Consume

```bash
# everything, with metadata
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic bookings --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true \
  --property print.timestamp=true --property print.headers=true

kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic bookings                    # only new messages
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic bookings --max-messages 5 --from-beginning
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic demo --partition 1 --offset 0   # one partition, from an offset
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic demo --group cli-reader --from-beginning  # as a group (commits offsets)
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --include 'bookings|payments'     # several topics by regex
```

Without `--group`, the console consumer uses a throw-away group and never disturbs the
services.

### Consumer groups

```bash
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups            # offsets + LAG
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group payment --members --verbose
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group payment --state  # Stable / Empty / Rebalancing
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group cli-reader
```

`LAG = LOG-END-OFFSET − CURRENT-OFFSET` is how many messages the group still has to process.

### Move a group's offsets (replay or skip)

The group must be **inactive** (no running members): stop the service first.

```bash
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group notification --all-topics \
     --reset-offsets --to-earliest --dry-run                              # preview, changes nothing
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group notification --all-topics \
     --reset-offsets --to-earliest --execute                              # replay everything
```

Other targets instead of `--to-earliest`:

| Option | Effect |
|---|---|
| `--to-latest` | skip everything pending |
| `--shift-by -2` | back up 2 messages per partition |
| `--to-datetime 2026-12-08T09:00:00.000` | first message at/after that time |
| `--to-offset 5` | an exact offset |

Use `--topic bookings` instead of `--all-topics` to move only one topic.

### Delete old records (truncate the head of a partition)

```bash
docker compose exec -T kafka sh -c 'cat > /tmp/delete.json' <<'EOF'
{"partitions": [{"topic": "demo", "partition": 0, "offset": 1}], "version": 1}
EOF
kbin kafka-delete-records.sh --bootstrap-server localhost:9092 --offset-json-file /tmp/delete.json
```

Not allowed on compacted topics (`POLICY_VIOLATION`).

### Inspect the files on disk

```bash
docker compose exec kafka ls /tmp/kafka-logs/bookings-0/
kbin kafka-dump-log.sh --files /tmp/kafka-logs/bookings-0/00000000000000000000.log --print-data-log
# | offset: 0 CreateTime: ... keySize: 1 valueSize: 336 ... key: 1 payload: {"id": ...
```

### Benchmarks

```bash
kbin kafka-producer-perf-test.sh --topic demo --num-records 50000 --record-size 200 --throughput -1 \
     --producer-props bootstrap.servers=localhost:9092 acks=all
kbin kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic demo --messages 50000
```

For reference, on this laptop: about 138k msg/s produced and 200k msg/s consumed.

---

## 6. Tracing this project

Start the stack, open the frontend (`http://localhost:8000`, or your `CATALOG_PORT`), and use
these side by side.

### 1. Application logs: the story in order

Each service logs every message it sends (`PUBLISHED`) and receives (`CONSUMED`), with
topic, key and offset:

```bash
docker compose logs -f catalog booking payment notification | grep -E "PUBLISHED|CONSUMED|EMAIL"
```

```text
booking-1       | PUBLISHED booking.requested -> bookings key=1
payment-1       | CONSUMED booking.requested <- bookings key=b'1' offset=0
notification-1  | EMAIL to=ane@example.com subject='We received your booking for ...'
payment-1       | PUBLISHED payment.succeeded -> payments key=1
booking-1       | CONSUMED payment.succeeded <- payments key=b'1' offset=0
booking-1       | PUBLISHED booking.confirmed -> bookings key=1
catalog-1       | CONSUMED booking.confirmed <- bookings key=b'1' offset=1
```

Follow one booking (key 1): `docker compose logs booking payment catalog | grep -E "key=(b')?1'?( |$)"`

### 2. The raw messages on the wire

```bash
make tail-bookings      # and in another terminal: make tail-payments
```

### 3. Who is behind? (lag)

```bash
make groups
```

```text
GROUP         TOPIC     PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
payment       bookings  0          4               4               0
notification  bookings  0          4               4               0
booking       payments  0          2               2               0
```

A non-zero `LAG` that keeps growing means that consumer is down or too slow. The empty
`CONSUMER-ID` column means the group has no running member.

### 4. The state each service derived from the events

```bash
curl -s localhost:8001/api/bookings/      | python3 -m json.tool
curl -s localhost:8002/api/payments/      | python3 -m json.tool
curl -s localhost:8003/api/notifications/ | python3 -m json.tool
curl -s localhost:8000/api/rooms/         | python3 -m json.tool
```

### 5. A UI

```bash
docker compose --profile ui up -d       # Kafka UI on http://localhost:8080
```

Browse topics and messages (with keys, partitions, offsets), consumer groups and lag, and
produce test messages from the browser.

### 6. Inject an event by hand

```bash
echo '99|{"id":"manual-1","type":"booking.requested","source":"me","time":"","data":{"booking_id":99,"email":"me@example.com","amount":"50.00","room_name":"Test"}}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic bookings --property parse.key=true --property key.separator='|'
```

payment charges it and publishes `payment.succeeded`, and notification emails. booking ignores
the payment because it has no booking 99, which shows that every service only trusts its own
data.

### Replay history into a service

```bash
docker compose stop notification            # the group must have no members
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group notification \
     --all-topics --reset-offsets --to-earliest --execute
docker compose start notification
docker compose logs -f notification         # re-CONSUMES everything, sends no duplicate EMAILs
```

### Kubernetes equivalents

```bash
kubectl -n hotel logs -f --prefix -l 'app in (catalog,booking,payment,notification)' --max-log-requests 10
kubectl -n hotel exec -it deploy/kafka -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic bookings --from-beginning --property print.key=true
kubectl -n hotel exec deploy/kafka -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --all-groups
kubectl -n hotel port-forward svc/kafka 29092:9092    # NOTE: advertised as kafka:9092, so host
                                                      # clients also need "127.0.0.1 kafka" in /etc/hosts
```

---

## 7. Delivery guarantees and idempotency

Kafka offers three delivery semantics, depending on when the consumer commits:

| Semantics | How | Risk |
|---|---|---|
| **At most once** | commit *before* processing | crash ⇒ message lost |
| **At least once** | commit *after* processing | crash ⇒ message processed twice |
| **Exactly once** | transactions (read-process-write within Kafka) | complexity; only covers Kafka-to-Kafka |

This project is effectively **at least once** (auto-commit every 5 s, so after a crash up to 5 s
of messages are redelivered), and a replay redelivers on purpose. So **every handler must be
idempotent** (safe to run twice):

| Service | Idempotency |
|---|---|
| payment | skips a `booking.requested` whose event `id` it already handled (`Payment.request_event_id` is unique) |
| notification | skips an event `id` it already emailed (`Notification.event_id` is unique) |
| booking | only moves a booking out of `PENDING` once; later payment events are ignored |
| catalog | `available - 1` per `booking.confirmed`. **Not idempotent**: a replay into a living catalog decrements twice. Try fixing it the same way. |

Why the event `id` and not `booking_id`: databases here are throw-away but topics are not.
Restart booking and ids start at 1 again, while the topic still holds old events for
booking 1. Keyed on `booking_id`, payment would think the *new* booking 1 was already
charged, and it would stay PENDING forever. In real systems use globally unique ids (UUIDs)
for entities too.

**Ordering:** all events of a booking share the key ⇒ same partition ⇒ processed in order by
each group. There is no ordering *across* topics: notification can receive `payment.succeeded`
before `booking.requested` if it's behind on one topic only.

**Graceful shutdown matters:** a consumer killed without `close()` stays a group member until
`session.timeout.ms` (45 s) expires. Until then its partitions are not reassigned and offsets
can't be reset. That's why `entrypoint.sh` forwards SIGTERM and `consume()` closes the
consumer on SIGTERM (stop takes ~1 s instead of a 10 s SIGKILL).

---

## 8. Features to explore next

| Feature | What it gives you | Try it here |
|---|---|---|
| **Partitions & scaling** | Parallel consumption: N partitions ⇒ up to N active members per group. | Alter `bookings` to 3 partitions, run 2 `consume` processes for payment. (Not 2 pods: each pod has its own SQLite.) |
| **Replication** | Survive broker loss: RF 3, `min.insync.replicas=2`, `acks=all`. | A 3-broker compose file (three KRaft nodes, voters `1@k1:9093,2@k2:9093,3@k3:9093`). Kill one, keep producing. |
| **Idempotent producer** | No duplicates from producer retries. | `"enable.idempotence": True` in `Producer({...})`. |
| **Transactions / exactly-once** | Atomically consume, produce and commit offsets. | payment: `init_transactions()`, `send_offsets_to_transaction()`, consumers with `isolation.level=read_committed`. |
| **Log compaction** | Topic as a table: latest value per key, forever. | A `rooms` topic (key = room id, value = availability) that catalog publishes and others read to rebuild state. |
| **Headers & tracing** | Metadata outside the payload: correlation ids, trace context. | Pass `headers=[("trace_id", ...)]` to `produce()`; print with `--property print.headers=true`. Then OpenTelemetry. |
| **Dead-letter topic** | Park poison messages instead of logging and skipping. | In `consume()`, on handler exception publish to `<topic>.dlq` with the error in a header. |
| **Retry topics** | Delayed retries without blocking the partition. | `payments.retry.1m` consumed after a delay. |
| **Schema Registry** | Enforced, versioned contracts (Avro/Protobuf/JSON Schema). | Add `confluentinc/cp-schema-registry`, use `confluent_kafka.schema_registry`. |
| **Kafka Connect** | Stream DBs/files into or out of Kafka without code (e.g. Debezium CDC). | `connect-standalone.sh` with the FileStreamSink to dump `bookings` to a file. |
| **Kafka Streams / ksqlDB / Flink** | Stateful stream processing: joins, windows, aggregations. | "Revenue per hotel per hour" from `payments`. |
| **Outbox pattern** | Make "save to DB + publish" atomic. | booking writes the event to an `outbox` table in the same transaction; a relay publishes it. Today a crash between `create()` and `publish()` loses the event. |
| **Security** | TLS encryption, SASL auth (SCRAM/OAuth), ACLs per topic/group. | `SASL_SSL` listener plus `kafka-acls.sh`. |
| **Quotas** | Limit producer/consumer bandwidth per client. | `kafka-configs.sh --alter --entity-type clients ...` |
| **Tiered storage** | Old segments in object storage (S3). | Production topic; Kafka 3.6+. |

---

## 9. Experiments

1. **Fan-out.** Book a room, run `make groups`: one message on `bookings` was read by three
   groups independently.
2. **Downtime is just lag.** `docker compose stop payment`, make 3 bookings (they stay
   PENDING), `make groups` (payment LAG 3), `docker compose start payment` (all confirm).
3. **A new reader sees history.** Run the laptop consumer from [§3](#talking-to-kafka-from-your-mac) with a
   new `group.id`: `auto.offset.reset=earliest` gives it every past event.
4. **Replay is safe (mostly).** Replay notification (no duplicate emails). Then replay
   catalog and watch availability go wrong (it isn't idempotent). Fix it.
5. **Ordering by key.** Create `demo` with 3 partitions, produce `a:1 b:2 a:3 c:4`, consume
   with `print.partition=true`: all `a` messages land in one partition, in order.
6. **Compaction rejects keyless writes.** `--add-config cleanup.policy=compact` on `demo`, then
   produce without a key: `InvalidRecordException`.
7. **Failure detection.** Kill payment with `docker compose kill payment` (no graceful
   close), then watch `--describe --group payment --state` stay `Stable` for ~45 s before it
   turns `Empty`. Compare with `docker compose stop payment` (`Empty` immediately).
8. **Wipe everything.** `docker compose down && docker compose up -d`: fresh topics, offsets
   and databases.

---

## 10. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| Client logs `Failed to resolve 'kafka:9092'` from your Mac | Use `localhost:29092`. `kafka:9092` is the advertised name only inside Docker. |
| `Failed to resolve 'kafka:9092'` **inside** Kubernetes pods | Cluster DNS is broken: `kubectl -n kube-system get pods` must show `coredns`. (Seen on a Docker Desktop cluster with no CoreDNS: reset Kubernetes in Docker Desktop settings.) |
| `Kafka not ready (...), retrying in 3s` at boot | Normal for a few seconds while the broker starts. |
| `Assignments can only be reset if the group 'x' is inactive` | A member is still in the group: stop the service; if it was killed, wait `session.timeout.ms` (45 s). |
| Messages produced but a consumer sees nothing | Check `make groups`: the group may already be at the end (`latest`), or a member is stuck. A new group with `auto.offset.reset=latest` skips history. |
| Service stuck, LAG growing | It's down, crashing in the handler (check logs for `Handler failed`), or exceeding `max.poll.interval.ms`. |
| Booking stuck in `PENDING` | payment down or lagging: `docker compose logs payment`, `make groups`. |
| `UNKNOWN_TOPIC_OR_PART` | Topic doesn't exist yet; `ensure_topics()` creates them when a consumer starts. |
| `InvalidRecordException: Compacted topic cannot accept message without key` | Compacted topics need keys. |
| `POLICY_VIOLATION` on delete-records | Not supported on compacted topics. |
| Odd env errors in K8s Kafka pod | Service named `kafka` injects `KAFKA_*` vars; keep `enableServiceLinks: false`. |
| Port already in use | `lsof -nP -iTCP:<port> -sTCP:LISTEN`, or change the host port (`CATALOG_PORT=8010`, see README). |

### References

- Apache Kafka docs: <https://kafka.apache.org/documentation/>
- Docker image: <https://hub.docker.com/r/apache/kafka>
- confluent-kafka-python: <https://docs.confluent.io/kafka-clients/python/current/overview.html>
- librdkafka configuration (every client setting): <https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md>
- Strimzi (Kafka on Kubernetes): <https://strimzi.io/>
