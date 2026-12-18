# The sandbox (DESIGN §15.2, D20, D51), from `./gradlew :sandbox:installDist`. Runs as a non-root user.
FROM eclipse-temurin:21.0.13_9-jre-noble@sha256:b4f9d2a0bc273417cf5219b7b832bbf0493ed500b7b57d5001d9f83374659060
# Every update Ubuntu has published for the base image's packages, security fixes included (D106, replacing D102's
# glibc-only upgrade): the digest pins the JRE and the starting point, and each build brings the OS packages up to date.
RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --no-install-recommends \
    && rm -rf /var/lib/apt/lists/*
RUN groupadd --system --gid 10001 sandbox \
    && useradd --system --uid 10001 --gid sandbox --no-create-home --shell /usr/sbin/nologin sandbox
WORKDIR /app
COPY sandbox/build/install/sandbox /app
USER 10001:10001
EXPOSE 8085
ENTRYPOINT ["/app/bin/sandbox"]
