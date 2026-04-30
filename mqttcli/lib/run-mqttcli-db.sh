#!/usr/bin/env bash
set -euo pipefail

: "${DB_NAME:=max}"
: "${DB_USER:=max}"
: "${DB_PASSWORD:?Set DB_PASSWORD before running this helper.}"
: "${DB_HOST:=127.0.0.1}"
: "${DB_PORT:=3306}"
: "${TTN_TOPIC:?Set TTN_TOPIC before running this helper.}"

mqttcli in-mqtt --disabled=false \
  remote --host 127.0.0.1 --port 1883 \
  session --client-id "mqttcli-db" \
  db --database "$DB_NAME" \
     --username "$DB_USER" \
     --password "$DB_PASSWORD" \
     --host "$DB_HOST" \
     --port "$DB_PORT" \
  sub --topic "$TTN_TOPIC"
