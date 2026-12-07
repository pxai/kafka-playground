#!/bin/sh
# Fresh SQLite on every start: migrate (and seed), run the Kafka consumer in the
# background and the Django HTTP server in the foreground.
set -e
python manage.py migrate --noinput
python manage.py consume &
exec python manage.py runserver 0.0.0.0:8000 --noreload
