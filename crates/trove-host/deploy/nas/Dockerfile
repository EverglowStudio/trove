FROM buildpack-deps:bookworm-curl@sha256:47829a8a72a39ce95fd43d0676572a3e6b7488caa2d6cadae9fe90b0ff77e755 AS trust
FROM debian:bookworm-slim@sha256:63a496b5d3b99214b39f5ed70eb71a61e590a77979c79cbee4faf991f8c0783e
ARG TROVE_REVISION
LABEL org.opencontainers.image.revision=$TROVE_REVISION
COPY --from=trust /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --chmod=0755 trove-nas trove /usr/local/bin/
COPY --chmod=0755 healthcheck /usr/local/bin/trove-healthcheck
ENTRYPOINT ["/usr/local/bin/trove-nas"]
CMD ["--config", "/config/nas.json", "run"]
