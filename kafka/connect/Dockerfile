# Kafka Connect with the two plugins this platform uses, baked in at build time:
#   Debezium SQL Server source  (Maven Central)
#   ClickHouse sink             (GitHub release)
# The Confluent image already ships the Avro converter.
ARG CP_VERSION=8.2.4

FROM alpine:3.22 AS plugins
ARG DEBEZIUM_VERSION=3.7.0.Final
ARG CLICKHOUSE_SINK_VERSION=v1.7.0
RUN apk add --no-cache curl unzip tar \
 && mkdir -p /plugins/clickhouse-kafka-connect \
 && curl -fsSL "https://repo1.maven.org/maven2/io/debezium/debezium-connector-sqlserver/${DEBEZIUM_VERSION}/debezium-connector-sqlserver-${DEBEZIUM_VERSION}-plugin.tar.gz" \
    | tar -xz -C /plugins \
 && curl -fsSL -o /tmp/clickhouse.zip \
    "https://github.com/ClickHouse/clickhouse-kafka-connect/releases/download/${CLICKHOUSE_SINK_VERSION}/clickhouse-kafka-connect-${CLICKHOUSE_SINK_VERSION}.zip" \
 && unzip -q /tmp/clickhouse.zip -d /plugins/clickhouse-kafka-connect

FROM confluentinc/cp-kafka-connect:${CP_VERSION}
COPY --from=plugins /plugins /opt/connectors
