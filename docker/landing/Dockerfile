# Image amont figée au digest ; dérivée uniquement pour corriger linux-libc-dev (CVE critique, non publiée en amont).
FROM ghcr.io/numerique-gouv/sites-conformes:4.4.0@sha256:62be5e83e9a85290c7c067400fe808c3754762cf7be4eaa90e794cb4931efa54

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends --only-upgrade linux-libc-dev \
    && rm -rf /var/lib/apt/lists/*
USER app
