FROM rust:1.100.1-bookworm@sha256:49b7b30d7c9511319995d1d5f6ad7a1859588064d6d8cb67dac487c548d71d86 AS builder
WORKDIR /tmp/acars_router
# hadolint ignore=DL3008,DL3003,SC1091
RUN set -x && \
    apt-get update && \
    apt-get install -y --no-install-recommends libzmq3-dev
COPY . .

# Keep cargo's git database on a tmpfs.
#
# On linux/arm/v7, built here under QEMU, the libgit2 inside cargo is a 32-bit
# build without large-file support, so readdir() on a directory whose inode
# numbers exceed 2^32 fails with EOVERFLOW ("Value too large for defined data
# type"). The builder's overlayfs passes the backing filesystem's 64-bit inodes
# straight through, so on an affected host libgit2 cannot enumerate
# objects/pack while resolving the acars_vdlm2_parser rev and reports
#   revspec 'dec75ad07d1a0fd20a7d1a606915a7b5ea40154d' not found
# even though that is the head of the dependency's default branch, and the
# amd64 and arm64 builds of the same commit resolve it. rustup hits the same
# thing in the same builds: the runs that fail carry eight "could not delete
# temp directory (os error 75)" warnings, the ones that pass carry none.
#
# tmpfs allocates inode numbers from the kernel's get_next_ino() counter, which
# is 32 bits wide and therefore cannot produce a value readdir() must reject.
# The database holds one small repository and is only wanted for this build, so
# it costs little memory and nothing is lost when the mount goes away.
#
# CARGO_NET_GIT_FETCH_WITH_CLI does not help: it replaces the network fetch,
# while the failure is in the revision lookup that follows it.
RUN --mount=type=tmpfs,target=/usr/local/cargo/git \
    cargo build --release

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
