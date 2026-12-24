# Same Rust version as .tool-versions
FROM rust:1.100.1-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY sim sim
# With --bin instead of -p, cargo would build in the simulator too.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,id=reel-target,target=/src/target \
    cargo build --locked --release -p reeld \
    && install target/release/reeld /usr/local/bin/reeld

FROM debian:trixie-slim
RUN useradd --system reel \
    && install -d -o reel -g reel /var/lib/reel
COPY --from=build /usr/local/bin/reeld /usr/local/bin/reeld
USER reel
ENV REEL_LISTEN=0.0.0.0:8080 REEL_GRPC_LISTEN=0.0.0.0:9000 REEL_DATA_DIR=/var/lib/reel
EXPOSE 8080 9000
ENTRYPOINT ["reeld"]
