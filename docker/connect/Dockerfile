# Kafka Connect with the Debezium Postgres connector, built from the plain Kafka image
# and the plugin archive that Debezium publishes on Maven Central.
FROM apache/kafka:4.1.2
ARG DEBEZIUM_VERSION=3.8.0.Final
USER root
ADD https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz /tmp/debezium.tar.gz
RUN mkdir -p /opt/plugins && tar -xzf /tmp/debezium.tar.gz -C /opt/plugins && rm /tmp/debezium.tar.gz
COPY connect.properties /opt/connect.properties
USER appuser
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect.properties"]
