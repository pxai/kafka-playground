#!/bin/sh
# Fresh SQLite on every start: migrate (and seed), then run the Kafka consumer and
# the Django HTTP server side by side.
#
# This shell stays as PID 1 and forwards SIGTERM to both children, so
# `docker compose stop` / pod deletion stops them in about a second and the consumer
# leaves its consumer group cleanly (instead of being SIGKILLed after 10s and
# lingering in the group until session.timeout.ms expires).
set -e
python manage.py migrate --noinput
set +e

python manage.py consume &
CONSUMER=$!
python manage.py runserver 0.0.0.0:8000 --noreload &
WEB=$!

trap 'kill -TERM $CONSUMER $WEB 2>/dev/null' TERM INT
wait $WEB
kill -TERM $CONSUMER $WEB 2>/dev/null
wait
