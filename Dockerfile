FROM rust:1.88.0-slim-bookworm AS builder
WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config libssl-dev build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --locked

RUN rm -rf src
COPY . .
RUN cargo build --release --locked --bin wearable-data-service

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 wearable \
    && useradd --uid 10001 --gid wearable --no-create-home wearable
WORKDIR /app1
COPY --from=builder /app/target/release/wearable-data-service ./wearable-data-service

ENV RUST_LOG=info
ENV APP_HOST=0.0.0.0
ENV APP_PORT=8080

USER wearable
EXPOSE 8080
CMD ["./wearable-data-service"]
