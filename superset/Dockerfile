# Superset on the ClickHouse warehouse: "E-commerce Analytics" (whole history) and
# "Live Orders" (today, every 10 seconds), both created by provision.py.
FROM apache/superset:4.1.1

USER root
RUN pip install --no-cache-dir "clickhouse-connect[sqlalchemy]==0.8.18"
COPY bootstrap.sh /app/bootstrap.sh
COPY provision.py /app/provision.py
RUN chmod +x /app/bootstrap.sh
USER superset
