# Build on the target architecture; do not force amd64 on ARM hosts.
FROM rust:1.88-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
COPY docs/database/schema.sql ./docs/database/schema.sql
RUN cargo build --release --locked --bin wearable-data-service

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 wearable \
    && useradd --uid 10001 --gid wearable --no-create-home wearable
WORKDIR /app
COPY --from=builder /build/target/release/wearable-data-service /usr/local/bin/wearable-data-service
COPY --chmod=0444 keys/public.pem ./keys/public.pem
RUN chmod 0755 /app /app/keys
ENV APP_HOST=0.0.0.0
ENV APP_PORT=8080
ENV JWT_PUBLIC_PEM_PATH=./keys/public.pem
USER wearable
EXPOSE 8080
CMD ["wearable-data-service"]
