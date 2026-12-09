SERVICES := catalog booking payment notification
KAFKA_BIN := /opt/kafka/bin
NS := hotel

.PHONY: up down logs ps topics groups tail-bookings tail-payments book images k8s-up k8s-down k8s-logs k8s-tail

## ---- Docker Compose ----
up:            ## build and start everything
	docker compose up -d --build

down:          ## stop and wipe everything (no data survives)
	docker compose down -v

logs:          ## follow logs of all services
	docker compose logs -f $(SERVICES)

ps:
	docker compose ps

topics:        ## list Kafka topics
	docker compose exec kafka $(KAFKA_BIN)/kafka-topics.sh --bootstrap-server localhost:9092 --list

groups:        ## consumer groups with offsets and lag
	docker compose exec kafka $(KAFKA_BIN)/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups

tail-bookings: ## stream every message on the bookings topic
	docker compose exec kafka $(KAFKA_BIN)/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic bookings --from-beginning --property print.key=true --property print.timestamp=true

tail-payments: ## stream every message on the payments topic
	docker compose exec kafka $(KAFKA_BIN)/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic payments --from-beginning --property print.key=true --property print.timestamp=true

book:          ## create a booking from the CLI (override: make book NIGHTS=20)
	curl -s -XPOST localhost:$${BOOKING_PORT:-8001}/api/bookings/ -H 'Content-Type: application/json' \
		-d '{"room_id":1,"room_name":"Aurora Grand - Standard Double","guest_name":"Ane","email":"ane@example.com","nights":$(or $(NIGHTS),2),"price_per_night":"89.00"}'; echo

## ---- Kubernetes ----
images:        ## build the service images (hotel-<service>:local)
	@for s in $(SERVICES); do docker build -t hotel-$$s:local --build-arg SERVICE=$$s . || exit 1; done

k8s-up: images ## deploy to the current kubectl context
	kubectl apply -k k8s/
	kubectl -n $(NS) rollout status deploy --timeout=180s

k8s-down:
	kubectl delete -k k8s/

k8s-logs:
	kubectl -n $(NS) logs -f --prefix -l 'app in (catalog,booking,payment,notification)' --max-log-requests 10

k8s-tail:      ## stream the bookings topic inside the cluster
	kubectl -n $(NS) exec -it deploy/kafka -- $(KAFKA_BIN)/kafka-console-consumer.sh \
		--bootstrap-server localhost:9092 --topic bookings --from-beginning --property print.key=true
