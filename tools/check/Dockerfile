FROM rust:1.101-bookworm@sha256:2c873f08f668851095c2df73442a1a3097ba696d5a3ad46b05b52b69cf6b2e19
RUN apt-get update && apt-get install -y --no-install-recommends cmake libsasl2-dev libssl-dev protobuf-compiler && rm -rf /var/lib/apt/lists/*
RUN rustup component add clippy rustfmt
ENV CARGO_TARGET_DIR=/build CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUSTUP_TOOLCHAIN=1.101.0
WORKDIR /work
