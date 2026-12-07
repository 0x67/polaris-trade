# Changelog

Version 0.2.0 is the first public release. Earlier versions were internal releases.

## [0.8.1](https://github.com/0x67/polaris-trade/compare/v0.8.0...v0.8.1) (2026-12-07)


### Documentation

* **datafeed:** refresh the nasdaq pipeline baseline on v0.8.0 ([#40](https://github.com/0x67/polaris-trade/issues/40)) ([19a1bb3](https://github.com/0x67/polaris-trade/commit/19a1bb3fe19a87845fed4a04861638f54a0c4ce2))

## [0.8.0](https://github.com/0x67/polaris-trade/compare/v0.7.1...v0.8.0) (2026-12-07)


### Features

* **orderbook:** clear books in one pass and flag venue clears ([#38](https://github.com/0x67/polaris-trade/issues/38)) ([460db1e](https://github.com/0x67/polaris-trade/commit/460db1ef608eda02d992df4e1e1e21b5988350cb))

## [0.7.1](https://github.com/0x67/polaris-trade/compare/v0.7.0...v0.7.1) (2026-12-07)


### Bug fixes

* **datafeed:** print the causes of a fatal startup error ([#36](https://github.com/0x67/polaris-trade/issues/36)) ([0435d2f](https://github.com/0x67/polaris-trade/commit/0435d2f5e5e231b8d152726331ff3c08632b71d2))

## [0.7.0](https://github.com/0x67/polaris-trade/compare/v0.6.0...v0.7.0) (2026-12-06)


### ⚠ BREAKING CHANGES

* **datafeed:** export metrics through observability v0.6.0 behind an exporter feature ([#34](https://github.com/0x67/polaris-trade/issues/34))
* **transport-core:** own the metrics gate and drop observability-core ([#33](https://github.com/0x67/polaris-trade/issues/33))

### Features

* **datafeed:** export metrics through observability v0.6.0 behind an exporter feature ([#34](https://github.com/0x67/polaris-trade/issues/34)) ([1a596bc](https://github.com/0x67/polaris-trade/commit/1a596bc43f5a3363f5a17b3715a71362e6ce72fc))
* **transport-core:** own the metrics gate and drop observability-core ([#33](https://github.com/0x67/polaris-trade/issues/33)) ([7970011](https://github.com/0x67/polaris-trade/commit/79700111a85016f2ab2a439321cabbe2fd0784cb))


### Refactor

* **datafeed:** move the binary entry point into the library ([#32](https://github.com/0x67/polaris-trade/issues/32)) ([54f8692](https://github.com/0x67/polaris-trade/commit/54f86929965080d33c01e3ea3dc5be0db057c60d))


### Documentation

* **workspace:** rerun the itch comparison on v0.6.0 with spread and memory ([#30](https://github.com/0x67/polaris-trade/issues/30)) ([f0a7542](https://github.com/0x67/polaris-trade/commit/f0a7542eceadac8e30ac156c124eb07887ef532c))

## [0.6.0](https://github.com/0x67/polaris-trade/compare/v0.5.1...v0.6.0) (2026-12-05)


### ⚠ BREAKING CHANGES

* **datafeed:** reserve the book's order tables from the config ([#29](https://github.com/0x67/polaris-trade/issues/29))

### Features

* **datafeed:** reserve the book's order tables from the config ([#29](https://github.com/0x67/polaris-trade/issues/29)) ([8c54c56](https://github.com/0x67/polaris-trade/commit/8c54c56cb382e88d9c561c760334eb74b88a2520))


### Documentation

* **workspace:** time the itch comparison over two full days on v0.5.1 ([#27](https://github.com/0x67/polaris-trade/issues/27)) ([208de51](https://github.com/0x67/polaris-trade/commit/208de513de85f0d3ae2bec398c8b5ca7ac7733bc))

## [0.5.1](https://github.com/0x67/polaris-trade/compare/v0.5.0...v0.5.1) (2026-12-04)


### Performance

* **nasdaq:** hash the adapter order table with fxhash ([#23](https://github.com/0x67/polaris-trade/issues/23)) ([18ac402](https://github.com/0x67/polaris-trade/commit/18ac40286397f5006949ad0ed53c199a341ba41e))
* **orderbook:** clear an instrument through its own level chains ([#26](https://github.com/0x67/polaris-trade/issues/26)) ([b1c18e0](https://github.com/0x67/polaris-trade/commit/b1c18e0758e813e06ec8177137c2404cc0834a22))
* **orderbook:** keep the touch at the tail of both soa level book sides ([#25](https://github.com/0x67/polaris-trade/issues/25)) ([3bf9dd5](https://github.com/0x67/polaris-trade/commit/3bf9dd50faf864e8e20b6f39c60d747902da65d3))
* **pipeline:** hash the instrument registry maps with fxhash ([#24](https://github.com/0x67/polaris-trade/issues/24)) ([a37e0e0](https://github.com/0x67/polaris-trade/commit/a37e0e046f69d0fa4251ec7d8c969d575dccfae5))


### Documentation

* **datafeed:** chart the nasdaq pipeline bench baseline ([#20](https://github.com/0x67/polaris-trade/issues/20)) ([f71e611](https://github.com/0x67/polaris-trade/commit/f71e6112d41b46833aea325afdd7e9b7526d2f0f))
* **workspace:** compare decode and book speed with other itch projects ([#22](https://github.com/0x67/polaris-trade/issues/22)) ([1b78ac0](https://github.com/0x67/polaris-trade/commit/1b78ac007869060984a9038498d019808be31cef))

## [0.5.0](https://github.com/0x67/polaris-trade/compare/v0.4.0...v0.5.0) (2026-12-03)


### ⚠ BREAKING CHANGES

* **replay:** bound capture replay memory and fail on a cut capture ([#17](https://github.com/0x67/polaris-trade/issues/17))

### Bug fixes

* **datafeed:** refuse a capture date that names no real day ([#18](https://github.com/0x67/polaris-trade/issues/18)) ([1f07e75](https://github.com/0x67/polaris-trade/commit/1f07e7503e879685b6de73951ba5429f5620ad7f))
* **replay:** bound capture replay memory and fail on a cut capture ([#17](https://github.com/0x67/polaris-trade/issues/17)) ([4af7faa](https://github.com/0x67/polaris-trade/commit/4af7faaced146890337011e390954fa883f4d916))

## [0.4.0](https://github.com/0x67/polaris-trade/compare/v0.3.0...v0.4.0) (2026-12-01)


### ⚠ BREAKING CHANGES

* **datafeed:** load venue adapter plugins at runtime ([#15](https://github.com/0x67/polaris-trade/issues/15))
* **plugin:** add a versioned C ABI for venue adapter plugins ([#14](https://github.com/0x67/polaris-trade/issues/14))
* **datafeed:** move signal, subscriber and recorder installs into the binary behind a bin feature ([#11](https://github.com/0x67/polaris-trade/issues/11))
* **datafeed:** replace boxed library errors with a typed feed error ([#6](https://github.com/0x67/polaris-trade/issues/6))

### Features

* **datafeed:** add a C ABI over the feed session with a generated header ([#12](https://github.com/0x67/polaris-trade/issues/12)) ([be9fc03](https://github.com/0x67/polaris-trade/commit/be9fc0319fac3fd1fb4e8f58d0d362dd639c53ba))
* **datafeed:** add a pull-based feed session with a builder ([#8](https://github.com/0x67/polaris-trade/issues/8)) ([21cdf85](https://github.com/0x67/polaris-trade/commit/21cdf859aa63a6febe9f33e13e7ed743aaf7ea2b))
* **datafeed:** load venue adapter plugins at runtime ([#15](https://github.com/0x67/polaris-trade/issues/15)) ([41d0304](https://github.com/0x67/polaris-trade/commit/41d0304385f3b44931e02c219c093f8f3ee994a7))
* **datafeed:** move signal, subscriber and recorder installs into the binary behind a bin feature ([#11](https://github.com/0x67/polaris-trade/issues/11)) ([03328ad](https://github.com/0x67/polaris-trade/commit/03328ad0bb8557b70e8bd2bfac0724bfc7992030))
* **datafeed:** replace boxed library errors with a typed feed error ([#6](https://github.com/0x67/polaris-trade/issues/6)) ([f032974](https://github.com/0x67/polaris-trade/commit/f032974f1cbe41d9e6117efd46aeb62a242d32cd))
* **plugin:** add a versioned C ABI for venue adapter plugins ([#14](https://github.com/0x67/polaris-trade/issues/14)) ([c84ee0b](https://github.com/0x67/polaris-trade/commit/c84ee0b70e77fa447ed764e58ebfe08c75863972))


### Performance

* **datafeed:** cut the per-record cost of the feed session handoff ([#10](https://github.com/0x67/polaris-trade/issues/10)) ([d3c1d77](https://github.com/0x67/polaris-trade/commit/d3c1d77b6e2b72d4cda16c2c9ba6159253da1fc0))
* **plugin:** cut the per-record cost of the plugin path ([#16](https://github.com/0x67/polaris-trade/issues/16)) ([c0c3eb5](https://github.com/0x67/polaris-trade/commit/c0c3eb59c256ec6dd56c4e643b152a926a17ffc5))


### Refactor

* **datafeed:** split the session loop into a per-batch step ([#7](https://github.com/0x67/polaris-trade/issues/7)) ([4d497e0](https://github.com/0x67/polaris-trade/commit/4d497e075691eff522d86583c37d2bd9c353ad8a))


### Tests

* **datafeed:** check the deployed binary's output, captures and shutdown ([#13](https://github.com/0x67/polaris-trade/issues/13)) ([24a27c0](https://github.com/0x67/polaris-trade/commit/24a27c0d097a68ed3ed990271a0711b1a2304c13))

## [0.3.0](https://github.com/0x67/polaris-trade/compare/v0.2.0...v0.3.0) (2026-11-26)


### Features

* **datafeed:** print the version with --version ([#3](https://github.com/0x67/polaris-trade/issues/3)) ([1634913](https://github.com/0x67/polaris-trade/commit/1634913caf94c9887f90f8b86d6669305858e628))


### Bug fixes

* **codegen:** write the provenance schema path with forward slashes on every host ([8cd7f66](https://github.com/0x67/polaris-trade/commit/8cd7f667b4ec916bf302bf2d91bfb92f345b6736))


### Tests

* **source-websocket:** bound the reconnect attempt in the backoff test ([5b814c2](https://github.com/0x67/polaris-trade/commit/5b814c2490e8fcf9fe3e5b838184327c57e6b553))


### Build

* **release:** attach datafeed binaries and installers to each release ([5a464c5](https://github.com/0x67/polaris-trade/commit/5a464c5499e2609bae7adeb2a0f2b4d262e038c2))
* **workspace:** check out text files with lf on every platform ([f2a8787](https://github.com/0x67/polaris-trade/commit/f2a87877d1e9fae2886c7e62b13220982078a6eb))


### CI

* **docs:** publish the workspace rustdoc to github pages on each tag ([45467f4](https://github.com/0x67/polaris-trade/commit/45467f4a1ba73830a7c9f1e2c910a01635cc0874))
* run the stable tests on linux, macos and windows ([a88cd3c](https://github.com/0x67/polaris-trade/commit/a88cd3c0c308aba2b66b0f65c9d5c51d85e26d3c))

## 0.2.0 (2026-11-25)


### ⚠ BREAKING CHANGES

* **workspace:** rename the definition tail, price band, status flag and dual-channel fields
* **pipeline:** declare the record types each venue adapter emits
* **events:** append the definition tail and raise the event bound to 176 bytes


### Features

* **venue-binance:** add a binance spot adapter with snapshot resync
* **venue-hyperliquid:** add a hyperliquid perpetuals adapter
* **events,pipeline:** resolve instruments by venue symbol and check venue price conversion
* **source-websocket:** add a websocket ingest source over tungstenite
* **pipeline:** add a fixture parity harness for hand-written adapters
* **pipeline:** declare the record types each venue adapter emits
* **events:** append the definition tail and raise the event bound to 176 bytes
* **workspace:** import the datafeed as the polaris-datafeed crate


### Bug fixes

* **deps:** bump url to 2.5.9 for RUSTSEC-2026-0592


### Refactor

* **workspace:** rename the definition tail, price band, status flag and dual-channel fields


### Documentation

* **workspace:** cite specifications by title and match the Apache license text


### Tests

* **datafeed:** label bench reports with stack position and windowed stage means
* **datafeed:** check per-stream publish and recovery through a two-stream test adapter
* **datafeed:** add the NASDAQ pipeline bench with its regression gate
* **fuzz:** carry the pbn fuzz targets and miri job into the monorepo


### CI

* **repo:** grant pull-requests read to the pr-title caller


## 0.1.1 (2026-11-16)


### Bug fixes

* **deps:** pin observability-core at observability-v0.2.2

### Documentation

* **lat:** fix wording slips

### CI

* **release:** rename the release-please caller to release-please.yml
