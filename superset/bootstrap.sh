#!/usr/bin/env bash
# Boot the Superset web server: migrate metadata DB, create admin, init roles,
# then run the server. Provisioning (DB connection + dashboard) is done by the
# separate superset-provision service once this server is healthy.
set -e

superset db upgrade

superset fab create-admin \
    --username "${ADMIN_USERNAME:-admin}" \
    --firstname Admin --lastname User \
    --email admin@example.com \
    --password "${ADMIN_PASSWORD:-admin}" || true

superset init

exec gunicorn -w 2 -b 0.0.0.0:8088 -t 120 --limit-request-line 0 --limit-request-field_size 0 \
    "superset.app:create_app()"
