FROM rust:1-bookworm AS builder
WORKDIR /build
ARG GIT_SHA=dev
ENV GIT_SHA=$GIT_SHA
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
RUN cargo build --release && strip target/release/dysync-bridge

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 bridge && mkdir -p /data && chown bridge /data
COPY --from=builder /build/target/release/dysync-bridge /usr/local/bin/dysync-bridge
USER bridge
ENV LISTEN=0.0.0.0:10202 DATA_DIR=/data
EXPOSE 10202
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD curl -fs http://127.0.0.1:10202/api/health || exit 1
ENTRYPOINT ["/usr/local/bin/dysync-bridge"]
