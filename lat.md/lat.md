# polaris-trade

Knowledge graph for polaris-trade: architecture of the transports, protocol clients, market-data pipeline, formats, venue parsers, tools and the datafeed binary in this workspace, design decisions behind each, and test specs.

This directory defines the high-level concepts, business logic, and architecture of this project using markdown. It is managed by [lat.md](https://www.npmjs.com/package/lat.md), a tool that anchors source code to these definitions. Install the `lat` command with `npm i -g lat.md` and run `lat --help`.

## Areas

One page per crate area; each describes the code as built.

- [[transports]]: transport crates, one page per crate.
- [[clients]]: protocol clients built on the transports, one page per crate, plus the wire-codec fuzz targets.
- [[events]]: fixed-layout normalized record contract, rtype bands and price convention.
- [[pipeline]]: source-agnostic ingest, venue-adapter seam, session model, egress sequencing, identity and versioned config.
- [[orderbook]]: order book reconstruction, venue policy seam, status machine and derived views.
- [[replay]]: capture, pcap and binary-dump replay containers with the pacing driver.
- [[codegen]]: wire-schema and record-schema generators, drift gates and emission invariants.
- [[formats]]: the MDC1 capture container and the PBN1 record format, one page per format.
- [[venues]]: generated venue parsers and shared plumbing, one page per crate.
- [[tools]]: command line tools, one page per tool.
- [[sources]]: ingest sources beyond the protocol clients, one page per crate.
- [[datafeed]]: the feed binary and library: session wiring, raw capture, the C ABI and test specs, one page each.
- [[plugin]]: the versioned C ABI a venue adapter plugin exports, its export macro and the host wrapper that runs it.
- [[exporter]]: the `observability` config block and the metrics exporter install the binaries share.
- [[broadcast]]: the SoupBinTCP rebroadcast server library.

## Proof and CI

Linux kernel paths are proven by running them in a privileged container; CI checks everything that runs without privilege, on every change.

- Linux check image (`scripts/kernel-proof/Dockerfile`): toolchain, nextest, DPDK with its pcap driver, bpftool and clang. It serves clippy, tests and link checks of the Linux-only crates from any development host. It proves correctness only; no performance number comes from it.
- Kernel proof (`scripts/transports-kernel-proof.sh`): runs the ignored kernel-path tests of [[io-uring]], [[afxdp]] and [[dpdk]] in that image, privileged: every io_uring receive path, every AF_XDP redirect mode on a fresh veth pair, DPDK over pcap devices, multicast joins, and io_uring refused without privilege. Each case checks payload bytes equal to the bytes sent. It is a local script for now, not a CI job.
- CI (`.github/workflows/`): calls the shared `0x67/ci` workflows to build, lint and test the whole workspace with default and portable feature sets. Both workspace jobs run the stable tests on Linux and Windows. macOS has no CI leg: development happens on macOS, where the pre-push hook runs the workspace clippy and nextest. The release PR and the `chore(release):` commit it merges as skip every `ci.yml` job, the fuzz jobs and the audit, since the release changes only version lines, the changelog and lockfile versions on code `main` already tested; the release PR runs one Linux `release-check` job instead, `cargo nextest run --workspace --locked`. It also links the DPDK driver on Linux, checks the replay crate's two opt-in gzip backends one at a time, tests the SoupBinTCP client without its `compressed` feature in the `member-defaults` job (the workspace feature list turns the feature on, see [[soupbintcp#Tests#Feature builds]]), checks `polaris-venue-nasdaq`, `polaris-orderbook` and `polaris-pipeline` each alone with default features in the `member-defaults` job (no workspace job builds them that way: the feature list turns on features of all three, and in the default-feature job the datafeed and the dev-dependencies of other members turn the same features on), builds `polaris-broadcast` alone in the same job and fails when its dependency tree holds a feed stack crate ([[broadcast#Placement]]), runs Miri over the pools, the bypass shell, the AF_XDP ring, the record decode in `polaris-events`, the library tests of `polaris-format-pbn`, the C ABI entry points of `polaris-datafeed-ffi` and the plugin ABI of `polaris-plugin` (their library tests, which call them from Rust), and replays the corpus of all ten fuzz targets. Miri leaves out `polaris-format-mdc`: it calls the zstd C library, which Miri cannot execute, and has no `unsafe` of its own. The zstd container tests of `polaris-format-pbn` are skipped under Miri for the same reason. `release-please.yml` calls the shared release-please workflow on every push to `main` and by hand: it opens a release PR that moves all twenty-four member versions together, and merging it tags `vX.Y.Z` on a draft Release. On that tag `release.yml`, generated by `dist` from `dist-workspace.toml`, builds the `datafeed` binary for Linux (gnu and musl), macOS and Windows, uploads the archives, checksums and shell and PowerShell installers, and publishes the Release; `docs.yml` publishes the workspace rustdoc to GitHub Pages.

## Documentation layout

Each kind of document has one file, and the others link to it. `CONTRIBUTING.md` has the same list as a table.

- `README.md` at the root: what the workspace is, how to install the `datafeed` binary, the crate list, the session throughput and decode cost, and one chart.
- `crates/<crate>/README.md`: what the crate is and how to use it. Its title is the package name, and the generic sections are named `Usage`, `Features`, `Configuration`, `Platform and privileges`, `Testing` and `License`, with `License` last.
- `BENCHMARKS.md` at the root: measured results and how they were taken. `crates/datafeed/BENCHMARKS.md`: how to run the datafeed benches, compare with the baseline and refresh it.
- `crates/datafeed/docs/testing.md`: the ignored datafeed tests that need local captures or a reference order book.
- `crates/formats/mdc/docs/format.md` and `crates/formats/pbn/docs/format.md`: the byte layout and version rules of MDC1 and PBN1, for someone writing another reader. [[formats]] has the design reasons.
- The `Venues and protocols` table in the root `README.md`: each venue, its protocol, what its crate has, and whether the `datafeed` binary runs it.
- `CONTRIBUTING.md`: toolchain, git hooks, checks, commit and release rules. `SECURITY.md`: vulnerability reports go through GitHub private reporting, and only the latest release gets fixes.
- `lat.md/`: architecture and design decisions. API details stay in rustdoc.
