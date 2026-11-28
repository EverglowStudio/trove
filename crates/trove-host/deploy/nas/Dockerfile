FROM debian:bookworm-slim@sha256:63a496b5d3b99214b39f5ed70eb71a61e590a77979c79cbee4faf991f8c0783e
ARG TROVE_REVISION
LABEL org.opencontainers.image.revision=$TROVE_REVISION
COPY --chmod=0755 trove-nas trove /usr/local/bin/
COPY --chmod=0755 healthcheck /usr/local/bin/trove-healthcheck
ENTRYPOINT ["/usr/local/bin/trove-nas"]
CMD ["--config", "/config/nas.json", "run"]
