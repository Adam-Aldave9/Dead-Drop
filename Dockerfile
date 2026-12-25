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

# Same Node version as .tool-versions
FROM node:22.17.0-slim AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci
COPY web .
RUN npm run build

FROM debian:trixie-slim
# deploy/reel.yaml names the same number.
RUN useradd --system --uid 999 reel \
    && install -d -o reel -g reel /var/lib/reel
COPY --from=build /usr/local/bin/reeld /usr/local/bin/reeld
COPY --from=web /web/dist /usr/local/share/reel/web
USER reel
ENV REEL_LISTEN=0.0.0.0:8080 REEL_GRPC_LISTEN=0.0.0.0:9000 REEL_DATA_DIR=/var/lib/reel \
    REEL_WEB_DIR=/usr/local/share/reel/web
EXPOSE 8080 9000
ENTRYPOINT ["reeld"]
