FROM rust:1.99.1-slim-bookworm AS builder

WORKDIR /build
RUN apt-get update \
    && apt-get install --no-install-recommends -y build-essential \
    && rm -rf /var/lib/apt/lists/*

ARG CARGO_BUILD_JOBS=2
COPY Cargo.toml Cargo.lock ./
COPY src/ ./src/
COPY funder.example.toml funder.secrets.example.toml ./
RUN cargo build --release --locked -j "${CARGO_BUILD_JOBS}"

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --home-dir /home/funder --shell /usr/sbin/nologin funder \
    && mkdir /config /state \
    && chown funder:funder /config /state

COPY --from=builder /build/target/release/funder /usr/local/bin/funder
COPY LICENSE /usr/share/doc/funder/copyright
ENV HOME=/home/funder \
    FUNDER_KEYPAIR_PATH=/run/funder/id.json \
    FUNDER_STATE_DIR=/state
WORKDIR /config
USER funder
ENTRYPOINT ["funder"]
CMD ["--help"]
