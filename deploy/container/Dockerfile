FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
ARG VARIANT=kafka
LABEL org.opencontainers.image.title="Franzfer" org.franzfer.variant=$VARIANT
RUN apt-get update && apt-get install -y --no-install-recommends libssl3 libsasl2-2 zlib1g libgcc-s1 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 10001 franzfer && useradd --system -u 10001 -g franzfer -M -s /usr/sbin/nologin franzfer \
    && mkdir -p /etc/franzfer /srv/franzfer/certs /srv/franzfer/state /srv/franzfer/exchange \
    && chown 10001:10001 /srv/franzfer/state /srv/franzfer/exchange
COPY --chmod=0555 .local/artifacts/${VARIANT}/franzfer /usr/bin/franzfer
USER 10001:10001
RUN /usr/bin/franzfer --version
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/bin/franzfer"]
CMD ["--config", "/etc/franzfer/franzfer.toml", "run"]
