"""Tiny Kafka helper used by every service.

Every message is a JSON envelope:
    {"id": "...", "type": "booking.requested", "source": "booking", "time": "...", "data": {...}}
and is keyed by booking id, so all events of one booking land in order on the same partition.
"""
import json
import logging
import os
import signal
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
SERVICE = os.environ.get("SERVICE_NAME", "unknown")

BOOKINGS = "bookings"
PAYMENTS = "payments"
TOPICS = [BOOKINGS, PAYMENTS]

log = logging.getLogger("events")
_producer = None


def publish(topic, event_type, data, key=None):
    global _producer
    if _producer is None:
        _producer = Producer({"bootstrap.servers": BOOTSTRAP, "client.id": SERVICE})
    event = {
        "id": str(uuid.uuid4()),
        "type": event_type,
        "source": SERVICE,
        "time": datetime.now(timezone.utc).isoformat(),
        "data": data,
    }
    _producer.produce(topic, key=None if key is None else str(key), value=json.dumps(event).encode())
    _producer.flush(10)
    log.info("PUBLISHED %s -> %s key=%s", event_type, topic, key)
    return event


def ensure_topics():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    futures = admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in TOPICS])
    for topic, future in futures.items():
        try:
            future.result(timeout=15)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def consume(topics, handler):
    """Block forever, calling handler(event) for every message on `topics`."""
    while True:
        try:
            ensure_topics()
            break
        except Exception as exc:  # Kafka not up yet
            log.warning("Kafka not ready (%s), retrying in 3s", exc)
            time.sleep(3)

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": SERVICE,  # one consumer group per service
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(topics)
    log.info("Consuming %s as group '%s'", topics, SERVICE)

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)  # docker stop / pod deletion
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.warning("Kafka error: %s", msg.error())
                continue
            event = json.loads(msg.value())
            log.info("CONSUMED %s <- %s key=%s offset=%s", event["type"], msg.topic(), msg.key(), msg.offset())
            try:
                handler(event)
            except Exception:
                log.exception("Handler failed for %s", event)
    finally:
        consumer.close()  # commits offsets and leaves the group right away
        log.info("Consumer closed, left group '%s'", SERVICE)
