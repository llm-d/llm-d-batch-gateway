# Build the Envoy Dynamic Module `.so` for Linux and load it into Envoy v1.38.9.
# Build from the `rust/` directory:
#   docker build -f crates/envoy-batch-filters/Dockerfile -t envoy-batch-filters .
FROM rust:bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    clang libclang-dev libssl-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY . .

RUN cargo build --release --manifest-path crates/envoy-batch-filters/Cargo.toml

FROM envoyproxy/envoy:v1.38.9

COPY --from=builder \
    /src/crates/envoy-batch-filters/target/release/libenvoy_batch_filters.so \
    /usr/local/lib/libenvoy_batch_filters.so
COPY crates/envoy-batch-filters/envoy.yaml /etc/envoy/envoy.yaml

ENV ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/usr/local/lib
ENTRYPOINT ["/usr/local/bin/envoy"]
CMD ["-c", "/etc/envoy/envoy.yaml", "--log-level", "info"]
