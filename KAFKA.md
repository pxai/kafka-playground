# Apache Kafka: a practical guide with Docker

A generic, hands-on guide to Kafka: run it in Docker, configure it, use it from the command
line, read its logs, and try its best-known features.

- Image: the official [`apache/kafka`](https://hub.docker.com/r/apache/kafka) (Kafka 3.9.0),
  in **KRaft** mode (no ZooKeeper).
- Commands are tested on that image unless marked *(not run here)*.
- For how Kafka is used **in this repo's hotel services**, see [SETUP.md](SETUP.md).

**Contents**

1. [Core concepts](#1-core-concepts)
2. [Setup](#2-setup)
3. [Configure](#3-configure)
4. [Run: everyday commands](#4-run-everyday-commands)
5. [Logs and monitoring](#5-logs-and-monitoring)
6. [Features](#6-features)
7. [Clients (Python)](#7-clients-python)
8. [Performance testing](#8-performance-testing)
9. [Production checklist](#9-production-checklist)
10. [Troubleshooting](#10-troubleshooting)

---

## 1. Core concepts

| Concept | Meaning |
|---|---|
| **Broker** | A Kafka server: stores data and serves clients. A cluster has several (3 is the usual minimum). |
| **Controller** | Brokers that hold the cluster metadata (topics, leaders, configs) in a Raft quorum: **KRaft**. A node can be `broker`, `controller` or both. |
| **Topic** | A named stream of records, stored as an append-only **log**. Reading does **not** delete; records expire by retention or compaction. |
| **Partition** | A topic is split into partitions, each an ordered log. Unit of parallelism and of ordering: order is guaranteed **only within a partition**. |
| **Offset** | Position of a record in a partition (0, 1, 2…). |
| **Record** | `key`, `value`, `headers`, `timestamp`. Kafka sees bytes only; the format (JSON, Avro, Protobuf…) is up to you. |
| **Key** | Picks the partition (`hash(key) % partitions`). Same key ⇒ same partition ⇒ ordered. `null` key ⇒ spread across partitions. |
| **Replica / leader / ISR** | Each partition has N replicas on different brokers. One is the **leader** (serves reads/writes); the others follow. Replicas that are caught up are **in-sync (ISR)**. |
| **Producer** | Writes records; chooses `acks`, batching, compression, idempotence, transactions. |
| **Consumer group** | Consumers with the same `group.id` share the partitions (each partition goes to one member). **Different groups each get all records** (fan-out). |
| **Committed offset** | Per group/partition "read up to here", stored in the internal topic `__consumer_offsets`. |
| **Rebalance** | Redistribution of partitions when members join or leave a group. |

```text
              topic "orders" (3 partitions, replication factor 3)
 producer ─▶  P0: [0][1][2][3][4]...   leader broker 1, followers 2,3
  (key)      P1: [0][1][2]...         leader broker 2, followers 3,1
             P2: [0][1][2][3]...      leader broker 3, followers 1,2
                    │
     group "billing" (2 members): member A ← P0,P1   member B ← P2
     group "email"   (1 member):  member C ← P0,P1,P2   (gets everything too)
```

---

## 2. Setup

### 2.1 One broker in one command

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:3.9.0
docker logs -f kafka            # wait for "Kafka Server started"
```

The defaults give a single-node KRaft broker advertised as `localhost:9092`. That works for
clients **on your machine**, but other containers can't use it (see listeners below). Data
lives inside the container: `docker rm` deletes it.

A helper used through this guide:

```bash
kbin() { docker exec -i kafka /opt/kafka/bin/"$@"; }
kbin kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### 2.2 One broker with Docker Compose (host + containers + persistence)

`docker-compose.yml`:

```yaml
services:
  kafka:
    image: apache/kafka:3.9.0
    container_name: kafka
    ports:
      - "29092:29092"                    # for clients on the host
    volumes:
      - kafka-data:/var/lib/kafka/data   # keep data across restarts (omit for throw-away)
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:29092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_LOG_DIRS: /var/lib/kafka/data
      # internal topics default to replication factor 3: impossible with one broker
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0

  # optional web UI: http://localhost:8080
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    ports: ["8080:8080"]
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
    depends_on: [kafka]

volumes:
  kafka-data:
```

```bash
docker compose up -d
docker compose ps
docker compose down        # stop, keep data
docker compose down -v     # stop and delete the data volume
```

**Listeners: the #1 Docker pitfall.** A client connects to the *bootstrap* address, receives
the broker's **advertised** address, then reconnects to *that*. So each kind of client needs a
listener whose advertised address it can reach:

```text
 app on your Mac   ──localhost:29092──▶ EXTERNAL  (advertised localhost:29092)
 app in a container ──kafka:9092──────▶ PLAINTEXT (advertised kafka:9092)
 controllers       ──:9093───────────▶ CONTROLLER (KRaft quorum traffic)
```

### 2.3 A 3-broker cluster (replication, failover)

Three nodes, each both broker and controller. Same `CLUSTER_ID` everywhere (any 22-char
base64 string; generate one with
`docker run --rm apache/kafka:3.9.0 /opt/kafka/bin/kafka-storage.sh random-uuid`).

```yaml
x-kafka: &kafka
  image: apache/kafka:3.9.0
  restart: unless-stopped

x-env: &env
  CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qk
  KAFKA_PROCESS_ROLES: broker,controller
  KAFKA_LISTENERS: INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:19092
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT
  KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
  KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
  KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093
  KAFKA_DEFAULT_REPLICATION_FACTOR: 3
  KAFKA_MIN_INSYNC_REPLICAS: 2
  KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
  KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
  KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
  KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0

services:
  kafka-1:
    <<: *kafka
    hostname: kafka-1
    ports: ["19092:19092"]
    environment:
      <<: *env
      KAFKA_NODE_ID: 1
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-1:9092,EXTERNAL://localhost:19092
  kafka-2:
    <<: *kafka
    hostname: kafka-2
    ports: ["19093:19092"]
    environment:
      <<: *env
      KAFKA_NODE_ID: 2
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-2:9092,EXTERNAL://localhost:19093
  kafka-3:
    <<: *kafka
    hostname: kafka-3
    ports: ["19094:19092"]
    environment:
      <<: *env
      KAFKA_NODE_ID: 3
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka-3:9092,EXTERNAL://localhost:19094
```

```bash
docker compose up -d
kc() { docker compose exec -T kafka-1 /opt/kafka/bin/"$@"; }
kc kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --replication
# NodeId ... Status: one Leader, two Followers
```

Host clients use `localhost:19092,localhost:19093,localhost:19094`.

### 2.4 Check it works

```bash
kbin kafka-topics.sh --version
kbin kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
kbin kafka-topics.sh --bootstrap-server localhost:9092 --create --topic hello
echo "it works" | kbin kafka-console-producer.sh --bootstrap-server localhost:9092 --topic hello
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic hello --from-beginning --max-messages 1
```

> zsh users: don't put flags in a variable (`BS="--bootstrap-server localhost:9092"`). zsh
> doesn't split it into words. Write the flags out, as this guide does.

---

## 3. Configure

### 3.1 How settings reach the broker

The `apache/kafka` image converts each `KAFKA_*` env var into a `server.properties` line:
drop `KAFKA_`, lowercase, `_` → `.`

| Env var | Property |
|---|---|
| `KAFKA_NUM_PARTITIONS=3` | `num.partitions=3` |
| `KAFKA_LOG_RETENTION_HOURS=24` | `log.retention.hours=24` |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` | `auto.create.topics.enable=false` |
| `KAFKA_MESSAGE_MAX_BYTES=5242880` | `message.max.bytes=5242880` |

Special ones: `CLUSTER_ID`; `KAFKA_HEAP_OPTS` (e.g. `-Xmx512m -Xms512m`; default 1 GB);
`KAFKA_LOG4J_ROOT_LOGLEVEL` / `KAFKA_LOG4J_LOGGERS` (see [logs](#53-log-levels)).
Alternatively mount your own file: `-v ./server.properties:/mnt/shared/config/server.properties`.

On Kubernetes, a Service named `kafka` injects `KAFKA_SERVICE_HOST`, `KAFKA_PORT`, etc.
into pods, and the image tries to read them as settings. Set `enableServiceLinks: false` on
the Kafka pod.

### 3.2 Three levels

| Level | Lives in | Change with | Takes effect |
|---|---|---|---|
| Broker | `server.properties` / env | edit + restart; some are dynamic via `kafka-configs.sh --entity-type brokers` | restart / live |
| Topic | cluster metadata | `kafka-configs.sh --entity-type topics` | live |
| Client | producer/consumer config | your code, or CLI `--producer-property` / `--consumer-property` / `--command-config file` | next client start |

A topic config overrides the broker default (`log.retention.hours` → `retention.ms`).

### 3.3 Broker settings worth knowing

| Setting | Default | Notes |
|---|---|---|
| `num.partitions` | 1 | for auto-created topics |
| `default.replication.factor` | 1 | use 3 in production |
| `min.insync.replicas` | 1 | with `acks=all`, replicas that must have a write; use 2 with RF 3 |
| `auto.create.topics.enable` | true | disable in production |
| `log.retention.hours` / `log.retention.bytes` | 168 / -1 | time / size retention |
| `log.segment.bytes` | 1 GB | segment file size |
| `message.max.bytes` | ~1 MB | max record batch size |
| `unclean.leader.election.enable` | false | true trades data loss for availability |
| `delete.topic.enable` | true | |
| `log.dirs` | `/tmp/kraft-combined-logs` (image: `/var/lib/kafka/data` when set) | where partitions live |

### 3.4 Topic settings

| Setting | Notes |
|---|---|
| `retention.ms`, `retention.bytes` | per-topic retention |
| `cleanup.policy` | `delete` (default), `compact`, or `compact,delete` |
| `min.insync.replicas` | per-topic override |
| `max.message.bytes` | per-topic override |
| `segment.ms`, `segment.bytes` | roll segments; retention/compaction only touch closed segments |
| `min.cleanable.dirty.ratio`, `delete.retention.ms` | compaction tuning |
| `compression.type` | `producer` (keep as sent), `zstd`, `lz4`, … |

```bash
kbin kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name hello \
     --add-config retention.ms=3600000,max.message.bytes=2097152
kbin kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name hello        # overrides
kbin kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name hello --all  # everything
kbin kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name hello \
     --delete-config retention.ms
kbin kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type brokers --entity-name 1 --all
```

### 3.5 Client settings

**Producer**

| Setting | Notes |
|---|---|
| `acks` | `0` no wait, `1` leader, `all` all ISR (default in modern clients) |
| `enable.idempotence` | no duplicates/reordering from retries (default on in the Java client ≥ 3.0) |
| `linger.ms`, `batch.size` | wait to batch: throughput vs latency |
| `compression.type` | `zstd`, `lz4`, `snappy`, `gzip` |
| `delivery.timeout.ms`, `retries` | how long/often to retry |
| `transactional.id` | enables transactions |
| `partitioner` | how keys map to partitions |

**Consumer**

| Setting | Notes |
|---|---|
| `group.id` | the consumer group |
| `auto.offset.reset` | `latest` (default) or `earliest`; used only when the group has no committed offset |
| `enable.auto.commit`, `auto.commit.interval.ms` | background commits every 5 s by default |
| `max.poll.interval.ms` | max time between polls before the member is kicked out |
| `session.timeout.ms`, `heartbeat.interval.ms` | failure detection (45 s / 3 s) |
| `partition.assignment.strategy` | `range`, `roundrobin`, `cooperative-sticky` |
| `group.instance.id` | static membership: restarts within the session timeout don't rebalance |
| `isolation.level` | `read_committed` hides aborted transactions |
| `fetch.min.bytes`, `fetch.max.wait.ms`, `max.poll.records` | fetch batching |

---

## 4. Run: everyday commands

All tools are in `/opt/kafka/bin`. Inside the container the broker is `localhost:9092`. Add
`--help` to any tool for all options.

### Topics

```bash
kbin kafka-topics.sh --bootstrap-server localhost:9092 --list
kbin kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3 --replication-factor 1
kbin kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
kbin kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --partitions 6   # only grows; remaps keys!
kbin kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic orders
kbin kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders                    # orders:0:42 = end offset per partition
```

### Produce

```bash
# interactive: type lines, Ctrl+D to finish
kbin kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders

# from a heredoc / pipe
kbin kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders <<'EOF'
{"id": 1, "total": 10}
{"id": 2, "total": 25}
EOF

# with keys, "key:value"
printf 'alice:1\nbob:2\nalice:3\n' | kbin kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
  --property parse.key=true --property key.separator=:

# with client settings
kbin kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
  --producer-property acks=all --producer-property compression.type=zstd
```

### Consume

```bash
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders                 # new records only
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true \
  --property print.timestamp=true --property print.headers=true                               # with metadata
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --partition 1 --offset 0
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --max-messages 10 --from-beginning
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --include 'orders|payments'    # regex over topics
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group cli     # as a group: commits offsets
```

Without `--group`, the console consumer uses a throw-away group and doesn't disturb anyone.

### Consumer groups

```bash
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups        # offsets + LAG
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group cli --members --verbose
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group cli --state  # Stable / Empty / Rebalancing
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group cli
```

`LAG = LOG-END-OFFSET − CURRENT-OFFSET`: records the group hasn't processed yet.

### Move a group's offsets (replay / skip)

The group must have **no active members**: stop its consumers first. A consumer killed
without closing stays a member until `session.timeout.ms` (45 s) passes.

```bash
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group cli --topic orders \
  --reset-offsets --to-earliest --dry-run          # preview
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group cli --topic orders \
  --reset-offsets --to-earliest --execute          # apply
```

| Instead of `--to-earliest` | Effect |
|---|---|
| `--to-latest` | skip everything pending |
| `--shift-by -10` | back up 10 records per partition |
| `--to-offset 42` | exact offset |
| `--to-datetime 2026-12-08T09:00:00.000` | first record at or after that time |
| `--by-duration PT1H` | records from the last hour |

Use `--all-topics` instead of `--topic` to move every topic of the group.

### Delete records (truncate a partition's head)

```bash
docker exec -i kafka sh -c 'cat > /tmp/delete.json' <<'EOF'
{"partitions": [{"topic": "orders", "partition": 0, "offset": 100}], "version": 1}
EOF
kbin kafka-delete-records.sh --bootstrap-server localhost:9092 --offset-json-file /tmp/delete.json
```

Everything before offset 100 in partition 0 is gone. Not allowed on compacted topics.

---

## 5. Logs and monitoring

### 5.1 Broker logs

```bash
docker logs -f kafka                         # stdout: the main server log
docker logs kafka 2>&1 | grep -E "ERROR|WARN"
docker logs --since 10m kafka
docker exec kafka ls /opt/kafka/logs/        # log files inside the container
docker exec kafka tail -f /opt/kafka/logs/server.log
```

| File in `/opt/kafka/logs` | Contains |
|---|---|
| `server.log` | everything at the root level |
| `controller.log` | KRaft controller decisions |
| `state-change.log` | partition leader/ISR changes |
| `log-cleaner.log` | compaction activity |
| `kafka-request.log` | request logging (when enabled) |
| `kafka-authorizer.log` | ACL decisions |
| `kafkaServer-gc.log` | JVM garbage collection |

### 5.2 Health checks

```bash
kbin kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status       # leader, epoch, voters
kbin kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --replication  # controller lag
kbin kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions   # should be empty
kbin kafka-topics.sh --bootstrap-server localhost:9092 --describe --unavailable-partitions        # should be empty
kbin kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups           # lag
kbin kafka-broker-api-versions.sh --bootstrap-server localhost:9092 | head -1                     # broker reachable?
```

### 5.3 Log levels

At start, with env vars (written into the generated `log4j.properties`):

```yaml
environment:
  KAFKA_LOG4J_ROOT_LOGLEVEL: WARN
  KAFKA_LOG4J_LOGGERS: "kafka.controller=INFO,kafka.coordinator.group=DEBUG"
```

At runtime, no restart (the logger must exist; list them with `--describe`):

```bash
kbin kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type broker-loggers --entity-name 1
kbin kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type broker-loggers --entity-name 1 \
     --add-config kafka.server.ReplicaManager=DEBUG
kbin kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type broker-loggers --entity-name 1 \
     --delete-config kafka.server.ReplicaManager                    # back to default
```

### 5.4 The data on disk

```bash
docker exec kafka sh -c 'ls /var/lib/kafka/data 2>/dev/null || ls /tmp/kraft-combined-logs'  # one dir per partition: orders-0, ...
kbin kafka-dump-log.sh --print-data-log \
     --files /var/lib/kafka/data/orders-0/00000000000000000000.log
# | offset: 0 CreateTime: ... keySize: 5 valueSize: 1 ... key: alice payload: 1
```

Each partition directory holds segment files: `.log` (records), `.index` (offset → position),
`.timeindex` (time → offset).

### 5.5 Client-side logging

- Java clients: set the `org.apache.kafka` logger level in your logging config.
- librdkafka clients (Python `confluent-kafka`, Go, .NET, Node): the `debug` property, e.g.
  `"debug": "broker,topic,msg"` or `"consumer,cgrp"` for group/rebalance details.
- CLI tools: `KAFKA_LOG4J_OPTS` or edit `/opt/kafka/config/tools-log4j.properties`.

### 5.6 Metrics *(not run here)*

Kafka exposes everything through JMX (`kafka.server`, `kafka.network`, `kafka.controller`
MBeans). Set `KAFKA_JMX_PORT=9101` and `KAFKA_JMX_HOSTNAME=localhost`, publish the port, and
connect with `jconsole localhost:9101`, or export to Prometheus with the
[JMX exporter](https://github.com/prometheus/jmx_exporter) Java agent. Key metrics:
`UnderReplicatedPartitions`, `OfflinePartitionsCount`, `ActiveControllerCount`,
`RequestHandlerAvgIdlePercent`, `BytesInPerSec`/`BytesOutPerSec`, and consumer lag (via
`kafka-consumer-groups.sh`, the UI, or Burrow/kafka-exporter).

### 5.7 Web UIs

- [Kafka UI](https://github.com/provectus/kafka-ui) (`provectuslabs/kafka-ui`, in the compose file above): topics, messages, groups, lag, configs, produce from the browser.
- Alternatives: [Redpanda Console](https://github.com/redpanda-data/console), [AKHQ](https://akhq.io/), Conduktor.

---

## 6. Features

### 6.1 Partitions and keys: ordering and parallelism

Records with the same key land in the same partition, in order:

```bash
kbin kafka-topics.sh --bootstrap-server localhost:9092 --create --topic demo --partitions 3
printf 'a:1\nb:2\na:3\nc:4\n' | kbin kafka-console-producer.sh --bootstrap-server localhost:9092 --topic demo \
  --property parse.key=true --property key.separator=:
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic demo --from-beginning --timeout-ms 5000 \
  --property print.key=true --property print.partition=true
# Partition:1  a  1
# Partition:1  a  3     ← all "a" together, in order
# Partition:1  c  4
# Partition:2  b  2
```

- Max parallelism of a group = number of partitions (extra members sit idle).
- **Adding partitions changes `hash(key) % n`**: existing keys may move, which breaks per-key
  ordering across the change. Choose a generous count up front.
- Rule of thumb: partitions ≈ target throughput ÷ per-consumer throughput, with headroom.

### 6.2 Consumer groups and rebalancing

- Same `group.id` ⇒ share the work (queue semantics). Different `group.id` ⇒ each gets everything (pub/sub).
- A member joining or leaving triggers a **rebalance**. Reduce disruption with
  `partition.assignment.strategy=cooperative-sticky` (incremental), and **static membership**
  (`group.instance.id`) so a quick restart doesn't rebalance at all.
- A slow handler that exceeds `max.poll.interval.ms` gets the member kicked out. Process faster,
  poll fewer records (`max.poll.records`), or raise the interval.
- Kafka 4.0 adds a new consumer group protocol (KIP-848, `group.protocol=consumer`) with
  server-side assignment.

### 6.3 Offsets, commits and replay

Offsets are committed per group and partition. When you commit decides the delivery guarantee:

| Commit… | Guarantee | On crash |
|---|---|---|
| before processing | at most once | records lost |
| after processing (typical) | **at least once** | records processed again ⇒ make handlers **idempotent** |
| atomically with output (transactions) | exactly once | n/a (Kafka-to-Kafka only) |

Replay = move the group's offset back ([§4](#move-a-groups-offsets-replay--skip)). A new group
with `auto.offset.reset=earliest` reads the full history.

### 6.4 Retention

Records are deleted per **closed segment** once older than `retention.ms` or when the partition
exceeds `retention.bytes`, whichever comes first:

```bash
kbin kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name demo \
     --add-config retention.ms=60000,segment.ms=10000      # keep ~1 minute
```

Infinite retention: `retention.ms=-1` (event store / source of truth).

### 6.5 Log compaction: a topic as a table

`cleanup.policy=compact` keeps at least the **latest record per key**. Good for changelogs,
current state, config. A `null` value (a *tombstone*) deletes the key.

```bash
kbin kafka-topics.sh --bootstrap-server localhost:9092 --create --topic prices --partitions 1 \
  --config cleanup.policy=compact --config segment.ms=1000 \
  --config min.cleanable.dirty.ratio=0.01 --config delete.retention.ms=1000      # aggressive, for the demo
for i in 1 2 3 4 5; do
  printf "apple:$i\npear:$i\n" | kbin kafka-console-producer.sh --bootstrap-server localhost:9092 --topic prices \
    --property parse.key=true --property key.separator=:
  sleep 1
done
printf 'banana:9\n' | kbin kafka-console-producer.sh --bootstrap-server localhost:9092 --topic prices \
  --property parse.key=true --property key.separator=:
sleep 30
kbin kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic prices --from-beginning --timeout-ms 5000 \
  --property print.key=true --property print.offset=true
# Offset:8   apple   5
# Offset:9   pear    5
# Offset:10  banana  9        ← older versions of apple/pear were compacted away
```

Compacted topics **reject records without a key** and don't support `kafka-delete-records.sh`.
Offsets keep their original numbers (gaps are normal). The active segment is never compacted.

### 6.6 Replication, ISR and `acks`: durability

Each partition has `replication-factor` copies. A write with `acks=all` is acknowledged when
all **in-sync** replicas have it, and is refused if fewer than `min.insync.replicas` are in sync.

Try it on the 3-broker cluster ([§2.3](#23-a-3-broker-cluster-replication-failover)):

```bash
kc kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3    # RF 3, min ISR 2 from broker defaults
kc kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
#   Partition: 0  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2

docker compose stop kafka-3
kc kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
#   Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2     ← new leader elected, ISR shrank
kc kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions
echo "x" | kc kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders --producer-property acks=all
#   ✓ accepted: 2 in sync ≥ min.insync.replicas=2

docker compose stop kafka-2
echo "y" | kc kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders --producer-property acks=all
#   ✗ NOT_ENOUGH_REPLICAS: durability is protected; reads still work

docker compose start kafka-2 kafka-3                 # followers catch up and rejoin the ISR
kc kafka-leader-election.sh --bootstrap-server localhost:9092 --election-type preferred --all-topic-partitions
#   leadership moves back to each partition's preferred (first) replica
```

| Setup | Survives | Notes |
|---|---|---|
| RF 1 | nothing | dev only |
| RF 3, `min.insync.replicas=2`, `acks=all` | 1 broker down with no data loss and writes still accepted | the standard production setting |
| `acks=1` | leader crash may lose acknowledged writes | faster |
| `unclean.leader.election.enable=true` | stays available with an out-of-date replica | may lose data |

### 6.7 Moving partitions between brokers *(not run here)*

```bash
docker compose exec -T kafka-1 sh -c 'cat > /tmp/topics.json' <<'EOF'
{"topics": [{"topic": "orders"}], "version": 1}
EOF
kc kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --topics-to-move-json-file /tmp/topics.json \
   --broker-list 1,2 --generate            # prints current + proposed plan; save the proposal to /tmp/plan.json
kc kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/plan.json --execute \
   --throttle 10000000                     # bytes/s, so it doesn't saturate the network
kc kafka-reassign-partitions.sh --bootstrap-server localhost:9092 --reassignment-json-file /tmp/plan.json --verify
```

The same mechanism changes a partition's replication factor (list more replicas in the plan).

### 6.8 Idempotent producer

With `enable.idempotence=true` the broker de-duplicates producer retries using a producer id
plus sequence numbers. No duplicates and no reordering within a partition, even when the
network flakes. Requires `acks=all`. Default in the Java client since 3.0; set it explicitly in
librdkafka-based clients (see [§7](#7-clients-python)).

### 6.9 Transactions and exactly-once

A transactional producer (`transactional.id`) writes to several partitions/topics **and**
commits consumer offsets atomically: all or nothing. Consumers with
`isolation.level=read_committed` never see aborted writes. This is the basis of exactly-once
read-process-write pipelines (and of Kafka Streams' `exactly_once_v2`).

Tested result (code in [§7](#transactions)):

```text
read_committed  : ['committed-1', 'committed-2']
read_uncommitted: ['committed-1', 'aborted-1', 'committed-2']
```

It only covers Kafka-to-Kafka. Writing to a database plus Kafka needs the **outbox pattern**
(write the event into a DB table in the same DB transaction; a relay or CDC publishes it).

### 6.10 Headers and timestamps

- **Headers**: key/value metadata outside the payload: trace ids (OpenTelemetry
  `traceparent`), content type, origin. Print with `--property print.headers=true`.
  Console producer: `--property parse.headers=true` and input like `h1:v1,h2:v2\tvalue`.
- **Timestamps**: `CreateTime` (set by the producer, default) or `LogAppendTime` (set by the
  broker), per topic via `message.timestamp.type`. Used for time-based retention and
  `--to-datetime` resets.

### 6.11 Quotas

Limit bandwidth per client id or user, so one noisy app can't starve the others:

```bash
kbin kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type clients --entity-name slow-app \
     --add-config producer_byte_rate=1048576,consumer_byte_rate=2097152
kbin kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type clients --entity-name slow-app
# Quota configs for client-id 'slow-app' are consumer_byte_rate=2097152.0, producer_byte_rate=1048576.0
```

The client sets `client.id=slow-app`; over the limit, the broker delays its responses.

### 6.12 Security: TLS, SASL, ACLs *(not run here)*

Three layers, configured per listener (`listener.security.protocol.map`):

| Layer | Options |
|---|---|
| Encryption | `SSL` / `SASL_SSL` listeners (TLS) |
| Authentication | mTLS certificates, or SASL: `PLAIN`, `SCRAM-SHA-512`, `OAUTHBEARER`, `GSSAPI` (Kerberos) |
| Authorization | ACLs with `authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer` (KRaft) |

```bash
# SCRAM user (stored in the cluster metadata)
kafka-configs.sh --bootstrap-server ... --alter --add-config 'SCRAM-SHA-512=[password=secret]' \
  --entity-type users --entity-name app1
# ACLs
kafka-acls.sh --bootstrap-server ... --add --allow-principal User:app1 --operation Write --topic orders
kafka-acls.sh --bootstrap-server ... --add --allow-principal User:app1 --operation Read --topic orders --group billing
kafka-acls.sh --bootstrap-server ... --list
```

Clients then need `security.protocol=SASL_SSL`, `sasl.mechanism=SCRAM-SHA-512` and
credentials; CLI tools take them via `--command-config client.properties`.

### 6.13 Kafka Connect: integrations without code

A framework that streams data between Kafka and external systems with **source** (into Kafka)
and **sink** (out of Kafka) connectors: JDBC, Debezium CDC (Postgres/MySQL changes as
events), S3, Elasticsearch, and hundreds more. Standalone mode in the broker image, with the
bundled file connector:

```bash
docker exec -i kafka sh -c 'cat > /tmp/worker.properties' <<'EOF'
bootstrap.servers=localhost:9092
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
offset.storage.file.filename=/tmp/connect.offsets
plugin.path=/opt/kafka/libs/connect-file-3.9.0.jar
EOF
docker exec -i kafka sh -c 'cat > /tmp/sink.properties' <<'EOF'
name=orders-to-file
connector.class=FileStreamSink
tasks.max=1
topics=orders
file=/tmp/orders.txt
EOF
docker exec -d kafka /opt/kafka/bin/connect-standalone.sh /tmp/worker.properties /tmp/sink.properties
sleep 20; docker exec kafka cat /tmp/orders.txt          # every record of "orders", one per line
```

In production run Connect in **distributed** mode (`connect-distributed.sh`, a REST API on
:8083, `POST /connectors`) as its own cluster.

### 6.14 Stream processing

| Tool | What |
|---|---|
| **Kafka Streams** | Java library: filter, map, join, windowed aggregations, state stores backed by compacted topics, exactly-once. Runs inside your app. |
| **ksqlDB** | SQL over streams (`CREATE STREAM`, `CREATE TABLE ... GROUP BY`). |
| **Apache Flink** | Distributed stream processor with Kafka source/sink; event time, large state. |
| Faust / Bytewax / Quix | Python options. |

### 6.15 Schema Registry

Kafka doesn't validate payloads. A schema registry (Confluent, Apicurio, Karapace) stores
versioned **Avro / Protobuf / JSON Schema** definitions; serializers embed a schema id in each
record and enforce **compatibility rules** (backward/forward/full) so producers can't break
consumers.

### 6.16 Other well-known features

| Feature | What it does |
|---|---|
| **KRaft** | Built-in Raft metadata quorum. ZooKeeper is deprecated, and **removed in Kafka 4.0**. Use an odd number of controllers (3 or 5). |
| **MirrorMaker 2** | Replicates topics, configs and consumer offsets between clusters (DR, geo, migration). Built on Connect: `connect-mirror-maker.sh`. |
| **Tiered storage** (3.6+) | Old segments offloaded to object storage (S3…) via a plugin: long retention, small disks. |
| **Share groups** (Kafka 4.x, KIP-932) | Queue-like consumption: many consumers on one partition, per-record acknowledgement. |
| **Rack awareness** | `broker.rack` spreads replicas across zones; `client.rack` lets consumers read from the nearest replica. |
| **Compression** | Per batch: `zstd` usually gives the best ratio, `lz4` the lowest CPU. |
| **Dead-letter topics** | A pattern, not a feature: send poison records to `<topic>.dlq` with error headers instead of blocking the partition. |

---

## 7. Clients (Python)

`pip install confluent-kafka` (librdkafka-based; `kafka-python` and `aiokafka` are pure-Python
alternatives). Bootstrap from the host: `localhost:29092` (compose in §2.2) or
`localhost:9092` (`docker run` in §2.1).

### Producer

```python
import json
from confluent_kafka import Producer

p = Producer({
    "bootstrap.servers": "localhost:29092",
    "enable.idempotence": True,      # implies acks=all
    "compression.type": "zstd",
    "linger.ms": 5,
})

def on_delivery(err, msg):
    if err:
        print("FAILED", err)
    else:
        print(f"ok {msg.topic()}[{msg.partition()}]@{msg.offset()}")

for i in range(10):
    p.produce("orders", key=f"customer-{i % 3}", value=json.dumps({"order": i}),
              headers=[("source", b"demo")], on_delivery=on_delivery)
    p.poll(0)                         # serve delivery callbacks
p.flush(10)                           # wait for everything before exiting
```

### Consumer (at-least-once with manual commits)

```python
import json, signal
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:29092",
    "group.id": "billing",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,                  # commit only after processing
    "partition.assignment.strategy": "cooperative-sticky",
})
c.subscribe(["orders"])

running = True
signal.signal(signal.SIGTERM, lambda *_: globals().update(running=False))
try:
    while running:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("error:", msg.error()); continue
        order = json.loads(msg.value())
        print(msg.key(), order)                   # ... process idempotently ...
        c.commit(message=msg, asynchronous=False)
finally:
    c.close()                                     # leave the group now, not after session.timeout.ms
```

Always `close()` on shutdown. In containers, make sure SIGTERM actually reaches the process
(PID 1 ignores signals it doesn't handle).

### Transactions

```python
from confluent_kafka import Producer, Consumer

tp = Producer({"bootstrap.servers": "localhost:29092", "transactional.id": "demo-tx-1"})
tp.init_transactions()

tp.begin_transaction(); tp.produce("payments-tx", value="committed-1"); tp.commit_transaction()
tp.begin_transaction(); tp.produce("payments-tx", value="aborted-1");   tp.abort_transaction()
tp.begin_transaction(); tp.produce("payments-tx", value="committed-2"); tp.commit_transaction()

c = Consumer({"bootstrap.servers": "localhost:29092", "group.id": "rc",
              "auto.offset.reset": "earliest", "isolation.level": "read_committed"})
c.subscribe(["payments-tx"])
# -> committed-1, committed-2   (aborted-1 is never delivered)
```

For consume-transform-produce, also call
`tp.send_offsets_to_transaction(consumer.position(consumer.assignment()), consumer.consumer_group_metadata())`
before `commit_transaction()`, so the input offsets commit atomically with the output.

---

## 8. Performance testing

```bash
kbin kafka-topics.sh --bootstrap-server localhost:9092 --create --topic perf --partitions 3
kbin kafka-producer-perf-test.sh --topic perf --num-records 500000 --record-size 200 --throughput -1 \
     --producer-props bootstrap.servers=localhost:9092 acks=all linger.ms=5 compression.type=lz4
kbin kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic perf --messages 500000
```

Compare `acks=1` vs `all`, `linger.ms` 0 vs 20, and compression types. A single broker in
Docker on a laptop did about 140k records/s produced and 200k/s consumed (200-byte records).

---

## 9. Production checklist

- [ ] ≥ 3 brokers, 3 (or 5) KRaft controllers on separate nodes, spread across racks/zones (`broker.rack`).
- [ ] `default.replication.factor=3`, `min.insync.replicas=2`, producers with `acks=all` + idempotence.
- [ ] `auto.create.topics.enable=false`; topics created explicitly (IaC/GitOps) with deliberate partition counts.
- [ ] Persistent volumes, fast disks; heap ~6 GB and let the OS page cache do the rest.
- [ ] TLS + SASL + ACLs; no `PLAINTEXT` outside a dev laptop.
- [ ] Monitoring: under-replicated/offline partitions, active controller count, request latency, disk, consumer lag; alerts on them.
- [ ] Retention sized to disks (or tiered storage); quotas for multi-tenant clusters.
- [ ] Idempotent consumers, a DLQ strategy, and schemas with compatibility rules.
- [ ] Rolling restarts one broker at a time, waiting for zero under-replicated partitions.
- [ ] On Kubernetes, an operator ([Strimzi](https://strimzi.io/)) rather than hand-written manifests.

---

## 10. Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| Client connects, then `Failed to resolve 'kafka:9092'` or timeouts | Advertised listener not reachable from that client. Host apps use the `EXTERNAL` port (`localhost:29092`). |
| `Connection refused` right after start | Broker still booting; check `docker logs kafka` for "Kafka Server started". |
| Internal topic errors on a single broker | Set the `*_REPLICATION_FACTOR` and `*_MIN_ISR` settings to 1 (§2.2). |
| Nodes of a cluster don't form a quorum | Different `CLUSTER_ID`s, wrong `KAFKA_CONTROLLER_QUORUM_VOTERS`, or the controller port isn't reachable. |
| `NOT_ENOUGH_REPLICAS` | Fewer ISR than `min.insync.replicas` with `acks=all`: brokers down or lagging. |
| `UNKNOWN_TOPIC_OR_PARTITION` | Topic missing and auto-create disabled (or the consumer doesn't auto-create). Create it. |
| Consumer gets nothing | Group already at the end (`auto.offset.reset=latest`, or committed offsets); check with `--describe --group`. |
| Lag keeps growing | Consumers down, crashing, too few partitions/members, or slow handlers. |
| Constant rebalancing | `max.poll.interval.ms` exceeded, crash loops, or short `session.timeout.ms`; use static membership and cooperative-sticky. |
| `Assignments can only be reset if the group ... is inactive` | Stop the consumers; after a hard kill wait `session.timeout.ms`. |
| `RecordTooLargeException` | Raise `max.message.bytes` (topic) plus the producer's `max.request.size` and the consumer's `max.partition.fetch.bytes`, or don't put big blobs in Kafka. |
| `InvalidRecordException: Compacted topic cannot accept message without key` | Compacted topics need keys. |
| `POLICY_VIOLATION` deleting records | Not supported on compacted topics. |
| Disk filling up | Retention too long; check `retention.ms`/`bytes`, compaction progress (`log-cleaner.log`). |
| Odd config errors in a Kubernetes pod | Service links injected `KAFKA_*` env vars: set `enableServiceLinks: false`. |
| Port already in use | `lsof -nP -iTCP:9092 -sTCP:LISTEN`, then stop that process or publish a different host port. |

### References

- Documentation: <https://kafka.apache.org/documentation/>
- Quickstart: <https://kafka.apache.org/quickstart>
- Docker image: <https://hub.docker.com/r/apache/kafka>
- librdkafka client settings: <https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md>
- confluent-kafka-python: <https://docs.confluent.io/kafka-clients/python/current/overview.html>
- Kafka Improvement Proposals (KIPs): <https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals>
