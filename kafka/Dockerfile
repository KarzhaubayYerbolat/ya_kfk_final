# Образ брокера Kafka с JMX Prometheus exporter (javaagent)
ARG BASE_IMAGE=confluentinc/cp-kafka:7.4.4
FROM ${BASE_IMAGE}

ARG JMX_AGENT_URL=https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.20.0/jmx_prometheus_javaagent-0.20.0.jar

USER root
RUN mkdir -p /opt/jmx && curl -fsSL -o /opt/jmx/jmx_prometheus_javaagent.jar "${JMX_AGENT_URL}"
COPY jmx-exporter.yml /opt/jmx/kafka.yml
USER appuser
