FROM apache/seatunnel:2.3.13

USER root

# Install only required SeaTunnel connectors (LocalFile + JDBC) for a minimal image
COPY docker/seatunnel/plugin_config /opt/seatunnel/config/plugin_config
RUN /opt/seatunnel/bin/install-plugin.sh 2.3.13

# Download PostgreSQL JDBC driver required by Jdbc Sink (not bundled in official image)
RUN curl -fsSL -o /opt/seatunnel/lib/postgresql-42.7.4.jar \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar

# Bake job configs inside image as default fallback (can also be overridden via bind mount)
COPY seatunnel/jobs /opt/seatunnel/jobs

WORKDIR /opt/seatunnel
