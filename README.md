# Aurora Hotels: Kafka microservices playground

A minimal hotel booking system made of 4 Django microservices that talk to each other
through Kafka. It runs with **Docker Compose** or **Kubernetes**.

Every service uses a local SQLite file inside its own container (`/tmp/<service>.sqlite3`),
so **nothing is persisted**: restart a container or pod and its data is gone. Kafka also runs
without a volume.

| Service        | Port (compose) | Responsibility                                          | Consumes             | Produces                                   |
|----------------|----------------|---------------------------------------------------------|----------------------|--------------------------------------------|
| `catalog`      | 8000           | Frontend (HTML) + room catalog & availability           | `bookings`           | – (calls booking over HTTP)                |
| `booking`      | 8001           | Booking API, owns booking status                        | `payments`           | `bookings`                                 |
| `payment`      | 8002           | Fake payment gateway (declines amounts > 1000 EUR)      | `bookings`           | `payments`                                 |
| `notification` | 8003           | "Sends" emails (stores + logs them)                     | `bookings`,`payments`| –                                          |
| `kafka`        | 29092 (host)   | Apache Kafka 3.9, single node, KRaft (no ZooKeeper)     |                      |                                            |

> **Kafka docs in this repo**
> - [KAFKA.md](KAFKA.md): a generic Kafka guide with Docker: setup (single node and a 3-broker
>   cluster), configuration, everyday commands, logs and monitoring, and well-known features.
> - [SETUP.md](SETUP.md): how Kafka is used *in this project*: topics, consumer groups,
>   message format, client settings, tracing a booking, delivery guarantees.

## Event flow

> A step-by-step, animated version of this flow is in [`docs/flow.html`](docs/flow.html):
> open it in a browser (`open docs/flow.html`).

### Architecture: who produces and who consumes

```mermaid
flowchart LR
    user([Browser]) -- "HTTP form" --> catalog
    catalog -- "HTTP POST /api/bookings/" --> booking

    subgraph kafka [Kafka]
        tb[[topic: bookings]]
        tp[[topic: payments]]
    end

    booking -- "booking.requested<br/>booking.confirmed<br/>booking.cancelled" --> tb
    payment -- "payment.succeeded<br/>payment.failed" --> tp

    tb -- "booking.requested" --> payment
    tp -- "payment.*" --> booking
    tb -- "booking.confirmed<br/>(availability -1)" --> catalog
    tb -- "all booking.*" --> notification
    tp -- "all payment.*" --> notification

    classDef svc fill:#e6f5c8,stroke:#00463c,color:#00463c
    classDef topic fill:#00463c,stroke:#00463c,color:#ffffff
    class catalog,booking,payment,notification svc
    class tb,tp topic
```

### One booking, step by step

```mermaid
sequenceDiagram
    autonumber
    actor U as Browser
    participant C as catalog
    participant B as booking
    participant KB as bookings topic
    participant P as payment
    participant KP as payments topic
    participant N as notification

    U->>C: POST /rooms/1/book/
    C->>B: POST /api/bookings/
    B->>B: save Booking (PENDING)
    B-)KB: booking.requested
    KB-)P: booking.requested
    KB-)N: booking.requested → "We received your booking"
    P->>P: charge (declined if > 1000 EUR)
    P-)KP: payment.succeeded | payment.failed
    KP-)N: payment.* → receipt / declined email
    KP-)B: payment.*
    B->>B: status = CONFIRMED | CANCELLED
    B-)KB: booking.confirmed | booking.cancelled
    KB-)C: booking.confirmed → room.available -= 1
    KB-)N: booking.* → confirmed / cancelled email
    U->>C: GET /bookings/ (auto-refresh shows the new status)
```

### Booking states

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /api/bookings/
    PENDING --> CONFIRMED: payment.succeeded
    PENDING --> CANCELLED: payment.failed
    CONFIRMED --> [*]
    CANCELLED --> [*]
```

Every message is a JSON envelope keyed by `booking_id`:

```json
{"id": "uuid", "type": "booking.requested", "source": "booking", "time": "2026-...", "data": {"booking_id": 1, "...": "..."}}
```

Each service is its own consumer group (`group.id` = service name), so every service gets
its own copy of each event.

## Layout

```
Dockerfile              one image recipe for all services (--build-arg SERVICE=<name>)
entrypoint.sh           migrate -> start Kafka consumer (background) -> runserver
docker-compose.yml
Makefile                shortcuts for everything below
shared/                 base Django settings + Kafka helper (publish/consume)
services/<name>/        manage.py + Django app (models, views, urls,
                        management/commands/consume.py = Kafka handlers)
k8s/                    kustomize manifests (namespace `hotel`)
docs/flow.html          standalone, animated explanation of the event flow
```

## Setup

You need Docker (with Compose v2) and, for the Kubernetes part, `kubectl` plus a local cluster
(Docker Desktop Kubernetes, minikube or kind). Nothing else: Python runs inside the containers.

---

## Option A: Docker Compose

### Boot

```bash
docker compose up -d --build        # or: make up
docker compose ps
```

**Port already in use?** (e.g. a Vite/React dev server on 8000) Every host port can be changed,
on the command line or in a `.env` file next to `docker-compose.yml`:

```bash
CATALOG_PORT=8010 docker compose up -d --build   # frontend on http://localhost:8010
# also: BOOKING_PORT (8001), PAYMENT_PORT (8002), NOTIFICATION_PORT (8003)
lsof -nP -iTCP:8000 -sTCP:LISTEN                  # see who holds a port
```

Only the host side changes; inside Docker every service still listens on 8000.

Open **http://localhost:8000** (or your `CATALOG_PORT`), book a room, and you're taken to `/bookings`, which refreshes
every 3s. The booking goes from `PENDING` to `CONFIRMED` (or `CANCELLED` if the total is
over 1000 EUR, e.g. 3 nights in the Penthouse), and the notifications appear below it.

Optional Kafka web UI on http://localhost:8080:

```bash
docker compose --profile ui up -d
```

### Use the APIs directly

```bash
# create a booking without the frontend (make book, or make book NIGHTS=20 to see a decline)
curl -XPOST localhost:8001/api/bookings/ -H 'Content-Type: application/json' \
  -d '{"room_id":1,"room_name":"Aurora Grand - Standard Double","guest_name":"Ane","email":"ane@example.com","nights":2,"price_per_night":"89.00"}'

curl localhost:8000/api/rooms/            # catalog (see `available` drop)
curl localhost:8001/api/bookings/         # bookings + status
curl localhost:8001/api/bookings/1/
curl localhost:8002/api/payments/
curl localhost:8003/api/notifications/?booking_id=1
curl localhost:8001/health/
```

### Trace changes

```bash
# 1. Application logs: every PUBLISHED / CONSUMED event and every "EMAIL" is logged
docker compose logs -f catalog booking payment notification       # make logs
docker compose logs -f booking payment | grep -E "PUBLISHED|CONSUMED"

# 2. Watch the raw events on each topic (key = booking_id)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic bookings --from-beginning \
  --property print.key=true --property print.timestamp=true      # make tail-bookings
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic payments --from-beginning \
  --property print.key=true                                       # make tail-payments

# 3. Topics, and consumer groups with their offsets and LAG (is anyone falling behind?)
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic bookings
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups   # make groups

# 4. Peek into a service's (throw-away) database
docker compose exec booking python manage.py shell -c \
  "from booking.models import Booking; [print(b.id, b.status, b.reason) for b in Booking.objects.all()]"

# 5. Inject an event by hand (here: a payment for booking 1) and watch the services react
echo '1|{"id":"manual","type":"payment.succeeded","source":"me","time":"","data":{"booking_id":1,"email":"x@example.com","amount":"1","reason":""}}' | \
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic payments --property parse.key=true --property key.separator='|'
```

From the host you can also reach Kafka at `localhost:29092` with any Kafka client.

### Experiments

```bash
docker compose stop payment        # book something: it stays PENDING, events pile up (see LAG)
docker compose start payment       # the payment service catches up from its committed offset
docker compose restart catalog     # catalog DB is wiped -> availability is re-seeded
```

### Shut down

```bash
docker compose down -v             # make down
```

---

## Option B: Kubernetes

The manifests use local images named `hotel-<service>:local` with `imagePullPolicy: IfNotPresent`.

### Build the images and make them visible to the cluster

```bash
for s in catalog booking payment notification; do
  docker build -t hotel-$s:local --build-arg SERVICE=$s .
done                                                              # make images
```

* **Docker Desktop Kubernetes**: nothing else to do, it shares the Docker image store.
* **minikube**: run `eval $(minikube docker-env)` *before* building, or afterwards
  `for s in catalog booking payment notification; do minikube image load hotel-$s:local; done`
* **kind**: `for s in catalog booking payment notification; do kind load docker-image hotel-$s:local; done`

### Boot

```bash
kubectl apply -k k8s/                                             # make k8s-up (builds too)
kubectl -n hotel get pods -w
kubectl -n hotel rollout status deploy --timeout=180s

kubectl -n hotel port-forward svc/catalog 8000:8000               # frontend -> http://localhost:8000 (use 8010:8000 if 8000 is busy)
kubectl -n hotel port-forward svc/booking 8001:8000               # (optional) APIs, as above
```

### Trace changes

```bash
# logs (all services, prefixed with the pod name)
kubectl -n hotel logs -f --prefix -l 'app in (catalog,booking,payment,notification)' --max-log-requests 10   # make k8s-logs
kubectl -n hotel logs -f deploy/payment

# events on the topics
kubectl -n hotel exec -it deploy/kafka -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic bookings --from-beginning --property print.key=true                # make k8s-tail

# consumer groups / lag
kubectl -n hotel exec deploy/kafka -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --all-groups

# cluster-level changes
kubectl -n hotel get events --sort-by=.lastTimestamp
kubectl -n hotel get pods,svc

# "no permanent data": kill a pod and watch it come back empty
kubectl -n hotel delete pod -l app=booking
```

### Shut down

```bash
kubectl delete -k k8s/                                            # make k8s-down
```

---

## Notes and limitations (it's a playground)

* `runserver` is used as the HTTP server and the Kafka consumer runs as a background process
  in the same container, so each pod has one SQLite file. Keep **1 replica** per service.
* Delivery is at-least-once; handlers are idempotent: payment and notification skip an event
  `id` they already handled, booking only moves out of `PENDING` once. See [SETUP.md](SETUP.md).
* Topics `bookings` and `payments` (1 partition each) are created at startup by the services.
* Config via env vars: `KAFKA_BOOTSTRAP_SERVERS`, `BOOKING_URL`, `NOTIFICATION_URL`,
  `PAYMENT_LIMIT` (default 1000), `PAYMENT_DELAY_SECONDS` (default 2, so you can see `PENDING`).
