# syntax=docker/dockerfile:1
# check=skip=UndefinedVar,UserExist # We use setpriv in the entrypoint instead of USER directive

# If you want to include a file in the Docker image, add it to .dockerignore.
#
# We use 5 (TODO: 6) stages:
# - deps: installs build dependencies and sets default values
# - tests: prepares a test image
# - release: builds release binaries
# - runtime: prepares the release image
# - runtime-distroless: prepares the alternative release image without a shell
# - TODO: Add a `monitoring` stage
#
# We first set default values for build arguments used across the stages.
# Each stage must define the build arguments (ARGs) it uses.

ARG RUST_VERSION=1.97.1

ARG FEATURES="default-release-binaries"
ARG SHORT_SHA
ARG IMAGE_VERSION

ARG UID=10001
ARG GID=${UID}
ARG USER="zebra"
ARG HOME="/home/${USER}"
ARG CARGO_HOME="${HOME}/.cargo"
ARG CARGO_TARGET_DIR="${HOME}/target"

# This stage prepares Zebra's build deps and captures build args as env vars.
FROM rust:${RUST_VERSION}-trixie AS deps
SHELL ["/bin/bash", "-xo", "pipefail", "-c"]

# Make the build platform available as a variable
ARG BUILDPLATFORM

# Build arguments and variables
ARG CARGO_INCREMENTAL
ENV CARGO_INCREMENTAL=${CARGO_INCREMENTAL:-0}

ARG CARGO_HOME
ENV CARGO_HOME=${CARGO_HOME}

ARG CARGO_TARGET_DIR
ENV CARGO_TARGET_DIR=${CARGO_TARGET_DIR}

# This stage builds tests without running them.
#
# We also download needed dependencies for tests to work, from other images.
# An entrypoint.sh is only available in this step for easier test handling with variables.
FROM deps AS tests

ARG SHORT_SHA
ARG FEATURES
ENV FEATURES=${FEATURES}

# Skip IPv6 tests by default, as some CI environment don't have IPv6 available
ARG SKIP_IPV6_TESTS
ENV SKIP_IPV6_TESTS=${SKIP_IPV6_TESTS:-1}

# This environment setup is almost identical to the `runtime` target so that the
# `tests` target differs minimally. In fact, a subset of this setup is used for
# the `runtime` target.
ARG UID
ENV UID=${UID}
ARG GID
ENV GID=${GID}
ARG USER
ENV USER=${USER}
ARG HOME
ENV HOME=${HOME}

RUN addgroup --quiet --gid ${GID} ${USER} && \
    adduser --quiet --gid ${GID} --uid ${UID} --home ${HOME} ${USER} --disabled-password --gecos ""

# Set the working directory for the build.
WORKDIR ${HOME}

ARG CARGO_HOME
ARG CARGO_TARGET_DIR

# Download and install cargo-nextest, curl and librocksdb-dev.
RUN apt-get -qq update && \
    apt-get -qq install -y --no-install-recommends librocksdb-dev curl && \
    mkdir -p "${CARGO_HOME}/bin" && \
    case ${BUILDPLATFORM:-linux/$(uname -m)} in \
        "linux/amd64"|"linux/x86_64") ARCH="linux" ;; \
        "linux/arm64"|"linux/aarch64") ARCH="linux-arm" ;; \
        *) echo "Unsupported architecture: ${BUILDPLATFORM:-linux/$(uname -m)}"; exit 1 ;; \
    esac && \
    curl -LsSf "https://get.nexte.st/latest/${ARCH}" | tar zxf - -C "${CARGO_HOME}/bin" && \
    apt-get -qq remove --purge -y curl && \
    apt-get -qq autoremove -y && \
    rm -rf /var/lib/apt/lists/* /tmp/*

# Link RocksDB dynamically for faster test builds.
ENV ROCKSDB_LIB_DIR="/usr/lib/"

# Copy source code first to ensure consistent timestamps
COPY --link --chown=${UID}:${GID} ./ ${HOME}

# Build Zebra test binaries using nextest, but don't run them.
# This also copies the necessary binaries to /usr/local/bin.
RUN [ -n "${SHORT_SHA}" ] && export SHORT_SHA="${SHORT_SHA}" || true; \
    cargo build --locked --release --features "${FEATURES}" --package zakura --bin zakurad && \
    cargo nextest run --locked --release --no-run --features "${FEATURES}" && \
    # Copy binaries to standard location
    cp ${CARGO_TARGET_DIR}/release/zakurad /usr/local/bin && \
    # Only copy zakura-checkpoints if the feature is enabled
    if echo "${FEATURES}" | grep -q "zakura-checkpoints"; then \
        cp ${CARGO_TARGET_DIR}/release/zakura-checkpoints /usr/local/bin; \
    fi && \
    # Set proper ownership
    chown -R ${UID}:${GID} ${CARGO_HOME} && \
    chown -R ${UID}:${GID} ${CARGO_TARGET_DIR}

COPY --link --chown=${UID}:${GID} ./docker/entrypoint.sh /usr/local/bin/entrypoint.sh

ENTRYPOINT [ "entrypoint.sh", "test" ]
CMD [ "cargo", "test" ]

# This stage builds the zakurad release binaries.
#
# It also adds `cache mounts` as this stage is completely independent from the
# `test` stage. The resulting binaries are used in the `runtime` stage.
# Release archives and both runtime image variants inherit these binaries.
# Default Cargo features enable BMI2/ADX Pasta assembly on x86-64.
# Use FEATURES="default-release-binaries,portable" for older x86-64 CPUs.
FROM deps AS release

ARG SHORT_SHA
ARG FEATURES
ENV FEATURES=${FEATURES}
# Compress debug sections with zlib, roughly 275 MB -> 110 MB on disk.
# Not zstd: std's backtrace symbolizer only reads zlib, and file:line would be lost.
ENV RUSTFLAGS="-C link-arg=-Wl,--compress-debug-sections=zlib"

# Set the working directory for the build.
ARG HOME
WORKDIR ${HOME}

ARG CARGO_HOME
ARG CARGO_TARGET_DIR

RUN --mount=type=bind,source=crates/xtask,target=crates/xtask \
    --mount=type=bind,source=crates/zakura-chain,target=crates/zakura-chain \
    --mount=type=bind,source=crates/zakura-mmr-tree,target=crates/zakura-mmr-tree \
    --mount=type=bind,source=crates/zakura-header-chain,target=crates/zakura-header-chain \
    --mount=type=bind,source=crates/zakura-consensus,target=crates/zakura-consensus \
    --mount=type=bind,source=crates/zakura-header-chain,target=crates/zakura-header-chain \
    --mount=type=bind,source=crates/zakura-jsonl-trace,target=crates/zakura-jsonl-trace \
    --mount=type=bind,source=crates/zakura-network,target=crates/zakura-network \
    --mount=type=bind,source=crates/zakura-mempool,target=crates/zakura-mempool \
    --mount=type=bind,source=crates/zakura-node-services,target=crates/zakura-node-services \
    --mount=type=bind,source=crates/zakura-quic,target=crates/zakura-quic \
    --mount=type=bind,source=crates/zakura-rt,target=crates/zakura-rt \
    --mount=type=bind,source=crates/zakura-rpc,target=crates/zakura-rpc \
    --mount=type=bind,source=crates/zakura-scheduler,target=crates/zakura-scheduler \
    --mount=type=bind,source=crates/zakura-sim,target=crates/zakura-sim \
    --mount=type=bind,source=crates/zakura-script,target=crates/zakura-script \
    --mount=type=bind,source=crates/zakura-state,target=crates/zakura-state \
    --mount=type=bind,source=crates/zakura-storage,target=crates/zakura-storage \
    --mount=type=bind,source=crates/zakura-test,target=crates/zakura-test \
    --mount=type=bind,source=crates/zakura-utils,target=crates/zakura-utils \
    --mount=type=bind,source=crates/zakurad,target=crates/zakurad \
    --mount=type=bind,source=Cargo.toml,target=Cargo.toml \
    --mount=type=bind,source=Cargo.lock,target=Cargo.lock \
    --mount=type=cache,target=${CARGO_TARGET_DIR} \
    --mount=type=cache,target=${CARGO_HOME} \
    [ -n "${SHORT_SHA}" ] && export SHORT_SHA="${SHORT_SHA}" || true; \
    cargo build --locked --release --features "${FEATURES}" --package zakura --bin zakurad && \
    cp ${CARGO_TARGET_DIR}/release/zakurad /usr/local/bin

# This stage starts from scratch using Debian and copies the built Zebra binaries
# from the `release` stage along with other binaries and files.
FROM debian:trixie-slim AS runtime

ARG FEATURES
ENV FEATURES=${FEATURES}

# Create a non-privileged user for running `zakurad`.
#
# We use a high UID/GID (10001) to avoid overlap with host system users.
# This reduces the risk of container user namespace conflicts with host accounts,
# which could potentially lead to privilege escalation if a container escape occurs.
#
# We do not use the `--system` flag for user creation since:
# 1. System user ranges (100-999) can collide with host system users
#   (see: https://github.com/nginx/docker-nginx/issues/490)
# 2. There's no value added and warning messages can be raised at build time
#   (see: https://github.com/dotnet/dotnet-docker/issues/4624)
#
# The high UID/GID values provide an additional security boundary in containers
# where user namespaces are shared with the host.
ARG UID
ENV UID=${UID}
ARG GID
ENV GID=${GID}
ARG USER
ENV USER=${USER}
ARG HOME
ENV HOME=${HOME}

# Install curl for healthchecks/downloads and adduser for user/group creation.
RUN apt-get -q update && \
    apt-get -q install -y --no-install-recommends \
    adduser \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* /tmp/*

RUN addgroup --quiet --gid ${GID} ${USER} && \
    adduser --quiet --gid ${GID} --uid ${UID} --home ${HOME} ${USER} --disabled-password --gecos ""

WORKDIR ${HOME}
RUN chown -R ${UID}:${GID} ${HOME}

# We're explicitly NOT using the USER directive here.
# Instead, we run as root initially and use setpriv in the entrypoint.sh
# to step down to the non-privileged user. This allows us to change permissions
# on mounted volumes before running the application as a non-root user.
# User with UID=${UID} is created above and used via setpriv in entrypoint.sh.
# setpriv is part of util-linux, already included in debian:trixie-slim.

COPY --link --from=release /usr/local/bin/zakurad /usr/local/bin/
COPY --link --chown=${UID}:${GID} ./docker/entrypoint.sh /usr/local/bin/entrypoint.sh

ENTRYPOINT [ "entrypoint.sh" ]
CMD ["zakurad"]

# Alternative runtime image without a shell, a package manager or an entrypoint
# script. It carries the same `zakurad` binary as `runtime`.
#
# The image never runs as root, so it can't change the ownership of mounted
# volumes: they must be writable by UID/GID 10001. Configure it with ZAKURA_*
# environment variables or `--config`; CONFIG_FILE_PATH and the legacy ZEBRA_*
# variables are features of entrypoint.sh.
#
# The Debian release of the base must match the one of the `deps` stage.
FROM gcr.io/distroless/cc-debian13:nonroot AS runtime-distroless

ARG FEATURES
ENV FEATURES=${FEATURES}

ARG UID
ARG GID
ARG HOME
ENV HOME=${HOME}

# The same defaults as entrypoint.sh.
ENV ZAKURA_STATE__CACHE_DIR=${HOME}/.cache/zakura
ENV ZAKURA_RPC__COOKIE_DIR=${HOME}/.cache/zakura

COPY --link --from=release /usr/local/bin/zakurad /usr/local/bin/

# WORKDIR creates missing directories as the current user. Creating the cache
# directory here gives a new named volume the right owner.
USER ${UID}:${GID}
WORKDIR ${HOME}/.cache/zakura
WORKDIR ${HOME}

ENTRYPOINT [ "/usr/local/bin/zakurad" ]
CMD [ "start" ]

# zcashd-compat runtime image, expects an externally prepared build context named
# `zcashd_compat` with a Linux executable at /bin/zcashd.
FROM runtime AS runtime-zcashd-compat

COPY --link --from=zcashd_compat /bin/zcashd /usr/local/bin/zcashd
RUN test -x /usr/local/bin/zcashd && /usr/local/bin/zcashd --version

# TODO: Add a `monitoring` stage
#
# This stage will be based on `runtime`, and initially:
#
# - run `zakurad` on Testnet
# - with mining enabled using S-nomp and `nheqminer`.
#
# We can add further functionality to this stage for further purposes.
