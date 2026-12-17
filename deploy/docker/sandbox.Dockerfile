# The sandbox (DESIGN §15.2, D20, D51), from `./gradlew :sandbox:installDist`. Runs as a non-root user.
FROM eclipse-temurin:21.0.13_9-jre-noble@sha256:b4f9d2a0bc273417cf5219b7b832bbf0493ed500b7b57d5001d9f83374659060
# glibc from Ubuntu's security updates (D102): CVE-2026-136270 is fixed in 2.39-0ubuntu8.13, and the base image still
# ships 8.12. Drop this upgrade once the base image carries the fix.
RUN apt-get update \
    && apt-get install -y --no-install-recommends --only-upgrade libc6 libc-bin locales \
    && rm -rf /var/lib/apt/lists/*
RUN groupadd --system --gid 10001 sandbox \
    && useradd --system --uid 10001 --gid sandbox --no-create-home --shell /usr/sbin/nologin sandbox
WORKDIR /app
COPY sandbox/build/install/sandbox /app
USER 10001:10001
EXPOSE 8085
ENTRYPOINT ["/app/bin/sandbox"]
