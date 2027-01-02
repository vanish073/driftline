# The one Driftline image; DRIFTLINE_ROLE picks what it runs (DESIGN §3.3). Built from the Boot jar that Gradle made on
# the host (`./gradlew :app:bootJar`), so no build runs inside Docker. Runs as a non-root user and needs no writable
# path but /tmp, so the root filesystem can be read-only (D80).
#
# The OpenTelemetry Java agent (DESIGN §13, D78) is fetched from Maven Central and checked against its SHA-256 (whose
# SHA-1 matches the one Central publishes). It is loaded always and stays off unless OTEL_JAVAAGENT_ENABLED=true.
#
# It is fetched in a stage of its own (D110): Maven Central now and then serves CI bytes that are not the jar, and ADD
# --checksum fails the whole build on the first bad copy. Here every try is checked against the SHA-256, a bad copy is
# thrown away and fetched again (five rounds, each from both of Central's hosts), and only a verified jar reaches the
# image below. The stage uses the pinned base image's own curl, so the build pulls and installs nothing new.
FROM eclipse-temurin:21.0.13_9-jre-noble@sha256:b4f9d2a0bc273417cf5219b7b832bbf0493ed500b7b57d5001d9f83374659060 AS otel-agent
ARG OTEL_AGENT_PATH=io/opentelemetry/javaagent/opentelemetry-javaagent/2.33.1/opentelemetry-javaagent-2.33.1.jar
ARG OTEL_AGENT_SHA256=e43a270df53c6f423e0ab157be9c27ccc01d5dc3232e162fe54777573db2f149
RUN for try in 1 2 3 4 5; do \
        for host in repo1.maven.org repo.maven.apache.org; do \
            rm -f /tmp/agent.jar; \
            curl -fsSL --retry 3 --retry-all-errors --connect-timeout 20 --max-time 300 \
                    -o /tmp/agent.jar "https://$host/maven2/$OTEL_AGENT_PATH" \
                && echo "$OTEL_AGENT_SHA256  /tmp/agent.jar" | sha256sum -c --status \
                && mv /tmp/agent.jar /opentelemetry-javaagent.jar && exit 0; \
            echo "otel-agent: try $try from $host gave $(sha256sum /tmp/agent.jar 2>/dev/null | cut -c1-64 || true)" \
                "(bytes: $(stat -c %s /tmp/agent.jar 2>/dev/null || echo none)), not $OTEL_AGENT_SHA256" >&2; \
        done; \
        [ "$try" = 5 ] || sleep $((try * 15)); \
    done; \
    echo "otel-agent: no verified copy after 5 rounds" >&2; exit 1

FROM eclipse-temurin:21.0.13_9-jre-noble@sha256:b4f9d2a0bc273417cf5219b7b832bbf0493ed500b7b57d5001d9f83374659060
# Every update Ubuntu has published for the base image's packages, security fixes included (D106, replacing D102's
# glibc-only upgrade): the digest pins the JRE and the starting point, and each build brings the OS packages up to date.
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*
# A fixed numeric user, so Kubernetes can check runAsNonRoot (D80).
RUN groupadd --system --gid 10001 driftline \
    && useradd --system --uid 10001 --gid driftline --no-create-home --shell /usr/sbin/nologin driftline \
    && mkdir -p /app/otel
WORKDIR /app
# The directory exists first, so --chmod applies to the jar alone (a directory COPY creates would get mode 444 too).
COPY --from=otel-agent --chmod=444 /opentelemetry-javaagent.jar /app/otel/opentelemetry-javaagent.jar
COPY app/build/libs/app-0.1.0-SNAPSHOT.jar /app/driftline.jar
ENV OTEL_JAVAAGENT_ENABLED=false
USER 10001:10001
EXPOSE 8080 9091
ENTRYPOINT ["java", "-javaagent:/app/otel/opentelemetry-javaagent.jar", "-jar", "/app/driftline.jar"]
