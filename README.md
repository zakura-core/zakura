<p align="center">
  <img width="500" height="133" src="https://zakura.com/assets/github/readme_banner.png" alt="Zakura banner">
</p>

[![Unit Tests](https://github.com/zakura-core/zakura/actions/workflows/tests-unit.yml/badge.svg)](https://github.com/zakura-core/zakura/actions/workflows/tests-unit.yml)
[![Lint](https://github.com/zakura-core/zakura/actions/workflows/lint.yml/badge.svg)](https://github.com/zakura-core/zakura/actions/workflows/lint.yml)
[![codecov](https://codecov.io/gh/zakura-core/zakura/branch/main/graph/badge.svg)](https://codecov.io/gh/zakura-core/zakura)
![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)

- [Getting Started](#getting-started)
  - [Installer](#installer)
  - [Docker](#docker)
  - [Manual Install](#manual-install)
- [Documentation](#documentation)
- [User support](#user-support)
- [Security](#security)
- [License](#license)

---

[**Zakura**](https://github.com/zakura-core/zakura/) is a consensus-compatible Zcash full node written in Rust, built for scale. Supporting payments at global scale requires on the order of 50k TPS, which translates to consensus processing at least 100 MB/s of block data. Today's chain peaks at 28 KB/s. With cryptographic optimizations to the Zcash protocol underway in [Project Tachyon](https://tachyon.z.cash/) and at [Valargroup](https://valargroup.dev), Zakura is the node implementation built to close that gap.

Zakura is forked from [Zebra](https://github.com/ZcashFoundation/zebra). This first release brings major improvements over existing Zcash node software:

- Performance: Blockchain sync is nearly 5× faster than Zebra. Block execution is notably faster than Zebra, especially on worst-case sandblast attacks.
- Pruning and snapshots: Native block pruning with configurable retention lets you operate a full node with substantially less disk space. We also publish snapshots (~11 GB pruned) that let you bootstrap a node 680× faster than syncing over the standard P2P network. See the [snapshots page](https://zakura.com/snapshots/).
- [zcashd compatibility](docs/zcashd-compat.md): A compatibility mode
  reproduces the legacy zcashd RPC interface, so existing wallets and
  integrations keep working.
- Experimental P2P v2: We are building a new P2P transport layer for Zakura nodes, currently off by default on Mainnet. The goals are sub-500ms worst-case block propagation, mempool aggregation (used in Tachyon), sync at the speed of your bandwidth, and a future-proofed gossip protocol. The v2 stack has known DoS risks and is not yet production-hardened.

## Getting Started

There are several ways to install the node software: an interactive installer that downloads the binary, Docker, or building from source or crates.io.

### Installer

The simplest way to install Zakura on a new machine is using the interactive installer:

```console
curl -fsSL https://zakura.com/install.sh | bash
```

The installer can set up either standard Zakura or its
[zcashd-compatible variant](docs/zcashd-compat.md).

### Docker

You can run Zakura using our [Docker
image](https://hub.docker.com/r/zakuracore/zakura/tags) or install it manually.
The zcashd-compatible split-container mode uses the
[zakuracore/zcashd:v1.4.4 image](https://hub.docker.com/r/zakuracore/zcashd/tags).

This command will run our latest release and sync it to the tip:

```sh
docker run -d \
  --name zakura \
  -p 8233:8233 \
  -v zakurad-cache:/home/zakura/.cache/zakura \
  zakuracore/zakura:latest
```

The `-p 8233:8233` flag exposes the P2P port so other Zcash nodes can connect to
yours, and `-v` persists the chain state across restarts (use port `18233` for
Testnet). For more information, see the image's
[Docker Hub page](https://hub.docker.com/r/zakuracore/zakura).

The `runtime-distroless` target of [`docker/Dockerfile`](docker/Dockerfile) builds
an alternative image for AMD64 and ARM64, with no shell and no entrypoint script:

```sh
docker build --file docker/Dockerfile --target runtime-distroless --tag zakura:distroless .
```

Releases publish it as `zakuracore/zakura:distroless-<version>`. It always runs as
UID/GID 10001, so mounted volumes must be writable by that user.
Configure it with `ZAKURA_*` environment variables or `--config`.

### Manual Install

Building Zakura requires [Rust](https://www.rust-lang.org/tools/install) and a
C++ compiler. Below are quick summaries for installing these dependencies.

[//]: # "The empty lines in the `summary` tag below are required for correct Markdown rendering."

<details><summary>

#### General Instructions for Installing Dependencies

</summary>

1. Install [`cargo` and `rustc`](https://www.rust-lang.org/tools/install).
2. Install a C++ compiler, such as `g++` or `clang` on Linux, Xcode on macOS,
   or Visual Studio's MSVC on Windows.

</details>

[//]: # "The empty lines in the `summary` tag below are required for correct Markdown rendering."

<details><summary>

#### Dependencies on Arch Linux

</summary>

```sh
sudo pacman -S rust gcc
```

</details>

Once you have the dependencies in place, you can install Zakura with:

```sh
cargo install --locked zakura
```

Alternatively, you can install it from GitHub:

```sh
cargo install --git https://github.com/zakura-core/zakura --tag v1.11.1 zakura
```

Sprout JoinSplit proof and signature verification is disabled by default. When
bootstrapping from a [snapshot](https://zakura.com/snapshots/), choose one at or
after NU7 activation for your network. The bundled Mainnet and Testnet
checkpoints cover NU7 activation, so syncing either network from genesis does
not need it. To fully verify pre-NU7 blocks above the last checkpoint, such as
on a custom Testnet, enable the `sprout` Cargo feature:

```sh
cargo build --locked --release --package zakura --features sprout
```

Builds without `sprout` stall if they encounter such a block with a JoinSplit;
they do not mark it as consensus-invalid. You can also add `--features sprout`
to `cargo install` when installing a build with historical verification support.

Standard x86-64 builds enable Pasta field assembly through the default
`x86_64-asm` Cargo feature. Both BMI2 and ADX CPU extensions are required;
`RUSTFLAGS` is not needed:

```sh
cargo build --locked --release --package zakura
```

This selects assembly at build time, with no CPU detection in arithmetic calls.
The node checks CPU compatibility once at startup and exits with a clear error
when either extension is missing. Official release binaries and Docker images
use the same default. AArch64 assembly selection is unchanged.

For an older x86-64 CPU, enable the `portable` override:

```sh
cargo build --locked --release --package zakura --features portable
```

The `portable` feature wins when both Cargo features are enabled, including
with `--all-features`. It only affects Pasta arithmetic: CPU-specific compiler
flags such as `-C target-cpu=native` can still emit instructions elsewhere that
require the build machine's CPU. Omit such flags when building a portable binary.

Builds that disable default features can still select assembly explicitly with
`--features x86_64-asm`, or through compiler target flags that enable BMI2 and ADX.

You can start Zakura by running

```sh
zakurad start
```

Run `zakurad start --help` for optional features and configuration details.

## Documentation

The Zakura maintainers provide the following resources:

- The [Zakura website](https://zakura.com/) for user guides and announcements.

- The [PQ transparent mining guide](docs/pq-transparent-mining.md) for pools
  using Zakura's coinbase or building their own.

- The [trusted block submission guide](docs/trusted-block-submission.md) for
  authenticated early relay and the recommended upstream-validation workflow.

- The [miner mesh guide](docs/miner-mesh.md) for announcing a mining gateway,
  the connections a node that mines or runs the miner mesh keeps to announced
  gateways, and the `getminermeshinfo` RPC.

- The [documentation of the public
  APIs](https://docs.rs/zakura/latest/zakurad/#zakura-crates) for the latest
  releases of the individual Zakura crates.

- The [documentation of the internal APIs](https://zakura-core.github.io/zakura/internal)
  for the `main` branch of the whole Zakura monorepo.

## User support

If Zakura doesn't behave the way you expected, [open an
issue](https://github.com/zakura-core/zakura/issues/new/choose). We regularly
triage new issues and we will respond.

If you want to chat with us, use the GitHub issues for now.

## Security

Zakura has a [responsible disclosure
policy](docs/security.md), which
we encourage security researchers to follow.

## License

Zakura is distributed under the terms of both the MIT license and the Apache
License (Version 2.0). Some Zakura crates are distributed under the [MIT license
only](LICENSE-MIT), because some of their code was originally from MIT-licensed
projects. See each crate's directory for details.

See [LICENSE-APACHE](LICENSE-APACHE) and [LICENSE-MIT](LICENSE-MIT).
