FROM rust:1.100.1-bookworm@sha256:49b7b30d7c9511319995d1d5f6ad7a1859588064d6d8cb67dac487c548d71d86 AS builder
WORKDIR /tmp/acars_router
# hadolint ignore=DL3008,DL3003,SC1091
RUN set -x && \
    apt-get update && \
    apt-get install -y --no-install-recommends libzmq3-dev
COPY . .

# Fetch git dependencies with the system `git` rather than the libgit2 built
# into cargo. On linux/arm/v7 (built here under QEMU) libgit2 is a 32-bit build
# without large-file support, so readdir() over a directory whose inodes exceed
# 2^32 - which is what the builder's overlayfs hands out on some hosts - fails
# with EOVERFLOW. cargo surfaces that as the rev simply not existing:
#   revspec 'dec75ad07d1a0fd20a7d1a606915a7b5ea40154d' not found
# even though it is the head of the dependency's default branch. Debian's git is
# built with LFS and enumerates those directories correctly.
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true

RUN cargo build --release

FROM ghcr.io/sdr-enthusiasts/docker-baseimage:base

ENV AR_LISTEN_UDP_ACARS=5550 \
    AR_LISTEN_TCP_ACARS=5550 \
    AR_LISTEN_UDP_VDLM2=5555 \
    AR_LISTEN_TCP_VDLM2=5555 \
    AR_LISTEN_UDP_HFDL=5556 \
    AR_LISTEN_TCP_HFDL=5556 \
    AR_LISTEN_UDP_IMSL=5557 \
    AR_LISTEN_TCP_IMSL=5557 \
    AR_LISTEN_UDP_IRDM=5558 \
    AR_LISTEN_TCP_IRDM=5558 \
    AR_LISTEN_UDP_XNG=5559 \
    AR_LISTEN_TCP_XNG=5559 \
    AR_LISTEN_ZMQ_ACARS=35550 \
    AR_LISTEN_ZMQ_VDLM2=35555 \
    AR_LISTEN_ZMQ_HFDL=35556 \
    AR_LISTEN_ZMQ_IMSL=35557 \
    AR_LISTEN_ZMQ_IRDM=35558 \
    AR_LISTEN_ZMQ_XNG=35559 \
    AR_SERVE_TCP_ACARS=15550 \
    AR_SERVE_TCP_VDLM2=15555 \
    AR_SERVE_TCP_HFDL=15556 \
    AR_SERVE_TCP_IMSL=15557 \
    AR_SERVE_TCP_IRDM=15558 \
    AR_SERVE_TCP_XNG=15559 \
    AR_SERVE_ZMQ_ACARS=45550 \
    AR_SERVE_ZMQ_VDLM2=45555 \
    AR_SERVE_ZMQ_HFDL=45556 \
    AR_SERVE_ZMQ_IMSL=45557 \
    AR_SERVE_ZMQ_IRDM=45558 \
    AR_SERVE_ZMQ_XNG=45559 \
    AR_ADD_PROXY_ID=true \
    AR_DISABLE_ACARS=false \
    AR_DISABLE_VDLM2=false \
    AR_DISABLE_HFDL=false \
    AR_DISABLE_IMSL=false \
    AR_DISABLE_IRDM=false \
    AR_DISABLE_XNG=false

SHELL ["/bin/bash", "-o", "pipefail", "-c"]
COPY rootfs /
# hadolint ignore=DL3008,DL3003,SC1091
RUN set -x && \
    KEPT_PACKAGES=() && \
    TEMP_PACKAGES=() && \
    KEPT_PACKAGES+=(libzmq5) && \
    apt-get update && \
    apt-get install -y --no-install-recommends \
    "${KEPT_PACKAGES[@]}" \
    "${TEMP_PACKAGES[@]}"\
    && \
    # clean up
    apt-get remove -y "${TEMP_PACKAGES[@]}" && \
    apt-get autoremove -y && \
    rm -rf /src/* /tmp/* /var/lib/apt/lists/*

COPY --from=builder /tmp/acars_router/target/release/acars_router /opt/acars_router
