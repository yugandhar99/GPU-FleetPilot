FROM python:3.12-slim-trixie@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS base

FROM base AS dependencies
WORKDIR /build
COPY requirements-runtime.lock .
RUN python -m pip install --no-cache-dir --disable-pip-version-check --only-binary=:all: \
    --require-hashes --target /python -r requirements-runtime.lock

FROM base AS runtime
LABEL org.opencontainers.image.title="GPU FleetPilot"
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app:/opt/python \
    FLEETPILOT_DB=/var/lib/fleetpilot/fleetpilot.sqlite
RUN apt-get -o APT::Update::Error-Mode=any update \
    && apt-get install -y --no-install-recommends --only-upgrade libzstd1=1.5.7+dfsg-1+deb13u1 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 fleetpilot \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /var/lib/fleetpilot fleetpilot \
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
