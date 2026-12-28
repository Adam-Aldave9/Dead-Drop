# Same Rust version as .tool-versions
FROM rust:1.100.1-slim-trixie AS rust
# They compile Kafka's client, which is written in C.
RUN --mount=type=tmpfs,target=/var/lib/apt/lists \
    apt-get update && apt-get install -y --no-install-recommends g++ make

FROM rust AS source
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY sim sim

FROM source AS build
# With --bin instead of -p, cargo would build in the simulator too.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,id=video-store-target,target=/src/target \
    cargo build --locked --release -p video-node \
    && install target/release/video-node /usr/local/bin/video-node

# Same Node version as .tool-versions
FROM node:22.17.0-slim AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web .
RUN npm run build

# The tests that need FFmpeg or the limits of Linux. Only `docker build --target linux-tests .` runs
# them.
FROM rust AS linux-tests
RUN --mount=type=tmpfs,target=/var/lib/apt/lists \
    apt-get update && apt-get install -y --no-install-recommends ffmpeg
WORKDIR /src
COPY --from=source /src .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo test --locked -p video-env -p video-worker -- --include-ignored

FROM debian:trixie-slim
RUN --mount=type=tmpfs,target=/var/lib/apt/lists \
    apt-get update && apt-get install -y --no-install-recommends ffmpeg
# deploy/video-store.yaml names the same number.
RUN useradd --system --uid 999 video-store \
    && install -d -o video-store -g video-store /var/lib/video-store
COPY --from=build /usr/local/bin/video-node /usr/local/bin/video-node
COPY --from=web /web/dist /usr/local/share/video-store/web
USER video-store
ENV VIDEO_LISTEN=0.0.0.0:8080 VIDEO_GRPC_LISTEN=0.0.0.0:9000 VIDEO_DATA_DIR=/var/lib/video-store \
    VIDEO_WEB_DIR=/usr/local/share/video-store/web
EXPOSE 8080 9000
ENTRYPOINT ["video-node"]
