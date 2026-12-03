FROM python:3.12-alpine@sha256:c5ba3deef00c7758561a0f03c26f44f10589263d40e732b8748e0d1f38f6dd89 AS base 

FROM base AS dependencies
WORKDIR /build
COPY requirements-runtime.lock .
RUN python -m pip install --no-cache-dir --disable-pip-version-check --only-binary=:all: \
    --require-hashes --target /python -r requirements-runtime.lock

FROM base AS patched
RUN apk add --no-cache \
    krb5-libs=1.22.3-r0 \
    libcrypto3=3.5.9-r1 \
    libssl3=3.5.9-r1 \
    zlib=1.4-r0

FROM patched AS bridge
COPY deploy/observability/bridge.py /opt/bridge.py
USER 65534:65534
EXPOSE 9094
HEALTHCHECK --interval=15s --timeout=4s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:9094/notifications', timeout=3).close()"]
CMD ["python", "/opt/bridge.py"]

FROM patched AS runtime
LABEL org.opencontainers.image.title="GPU FleetPilot"
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app:/opt/python \
    FLEETPILOT_DB=/var/lib/fleetpilot/fleetpilot.sqlite
RUN addgroup -S -g 10001 fleetpilot \
    && adduser -S -D -H -u 10001 -G fleetpilot -h /var/lib/fleetpilot fleetpilot \
    && install -d -m 0750 -o 10001 -g 10001 /var/lib/fleetpilot
COPY --from=dependencies /python /opt/python
WORKDIR /app
COPY fleetpilot ./fleetpilot
USER 10001:10001
EXPOSE 8000
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=15s --start-period=15s --timeout=4s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/ready', timeout=3).close()"]
CMD ["python", "-m", "fleetpilot.runtime"]

FROM runtime AS scheduler
ENV FLEETPILOT_ROLE=scheduler

FROM runtime AS inference-worker
ENV FLEETPILOT_ROLE=inference

FROM runtime AS recovery-controller
ENV FLEETPILOT_ROLE=recovery FLEETPILOT_RECOVERY_POLICY={}

FROM runtime AS api
ENV FLEETPILOT_ROLE=api
