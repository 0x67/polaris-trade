# Changelog

Version 0.2.0 is the first public release. Earlier versions were internal releases.

## [0.13.0](https://github.com/0x67/polaris-trade/compare/v0.12.0...v0.13.0) (2026-12-17)


### ⚠ BREAKING CHANGES

* **broadcast:** read the upstream password by secret name ([#146](https://github.com/0x67/polaris-trade/issues/146))
* **exporter:** read otlp header values by secret name ([#145](https://github.com/0x67/polaris-trade/issues/145))
* **datafeed:** read the soupbintcp password and broker credentials by name ([#144](https://github.com/0x67/polaris-trade/issues/144))

### Features

* **broadcast:** read the upstream password by secret name ([#146](https://github.com/0x67/polaris-trade/issues/146)) ([5bebb34](https://github.com/0x67/polaris-trade/commit/5bebb34278b1abe87285be74aba6b24b0420ed59))
* **credentials:** add the renewal call a provider implements ([#151](https://github.com/0x67/polaris-trade/issues/151)) ([bfb717c](https://github.com/0x67/polaris-trade/commit/bfb717c1ebeb7ffedaeb0f9d23564173bdfd7716))
* **credentials:** add the renewal schedule and its failure backoff ([#150](https://github.com/0x67/polaris-trade/issues/150)) ([e96a4e4](https://github.com/0x67/polaris-trade/commit/e96a4e4641f6c069ea7ecc2dbc8a57936286f797))
* **credentials:** add the secret type and errors ([#140](https://github.com/0x67/polaris-trade/issues/140)) ([248a349](https://github.com/0x67/polaris-trade/commit/248a3498cef50f2484a9c1cdc0c39ed3a27a4b9b))
* **credentials:** adopt newer stored tokens and log a credential's expiry ([#154](https://github.com/0x67/polaris-trade/issues/154)) ([8a1b9c6](https://github.com/0x67/polaris-trade/commit/8a1b9c603dbbfb1edf8bac0ea61193018787ef89))
* **credentials:** keep token fields in a memory or keychain store ([#147](https://github.com/0x67/polaris-trade/issues/147)) ([d09e0cd](https://github.com/0x67/polaris-trade/commit/d09e0cd4d2893aca80c0ec6b08b64164c4abf325))
* **credentials:** load a renewable credential's static fields and stored tokens ([#148](https://github.com/0x67/polaris-trade/issues/148)) ([1cf2ecf](https://github.com/0x67/polaris-trade/commit/1cf2ecf590f45e8d5bd41386ed4df39dae6c45ca))
* **credentials:** look up secrets by name ([#141](https://github.com/0x67/polaris-trade/issues/141)) ([744f169](https://github.com/0x67/polaris-trade/commit/744f169e685f927a3e0e3eca7c6be9a552870507))
* **credentials:** read a credential's current fields through a handle ([#149](https://github.com/0x67/polaris-trade/issues/149)) ([084e013](https://github.com/0x67/polaris-trade/commit/084e0130df7d76cb96a5536e71570913aac0c692))
* **credentials:** read macOS Keychain items through security ([#143](https://github.com/0x67/polaris-trade/issues/143)) ([0afb10b](https://github.com/0x67/polaris-trade/commit/0afb10bcc063095a7b66afddc3a8a9859e37cdb9))
* **credentials:** read token expiries from a JWT or expires_in ([#156](https://github.com/0x67/polaris-trade/issues/156)) ([0e8af6e](https://github.com/0x67/polaris-trade/commit/0e8af6ec7c5a6f96827f33e289374c891872a801))
* **credentials:** refresh or log in, backing off a replaced session ([#158](https://github.com/0x67/polaris-trade/issues/158)) ([10633b1](https://github.com/0x67/polaris-trade/commit/10633b1c7e8fd554b99114e43e7fad6f98f9f9e0))
* **credentials:** renew a due credential, then save and publish its tokens ([#152](https://github.com/0x67/polaris-trade/issues/152)) ([82fe067](https://github.com/0x67/polaris-trade/commit/82fe06714e7a353d634f4c8e85dfb4936fbfe54d))
* **credentials:** retry a failed token save at the next poll ([#153](https://github.com/0x67/polaris-trade/issues/153)) ([e78a1ef](https://github.com/0x67/polaris-trade/commit/e78a1efac1fd7adcbfee1be94e60526cd50f2826))
* **credentials:** run a renewal on its own thread ([#155](https://github.com/0x67/polaris-trade/issues/155)) ([d5e57bc](https://github.com/0x67/polaris-trade/commit/d5e57bc577251300192ed92c4267e94221a575a3))
* **credentials:** wait for a 2FA approval on the attempt's clock ([#157](https://github.com/0x67/polaris-trade/issues/157)) ([40cc409](https://github.com/0x67/polaris-trade/commit/40cc409ebb9c23f6599fe2d0c429425caf774667))
* **datafeed:** read the soupbintcp password and broker credentials by name ([#144](https://github.com/0x67/polaris-trade/issues/144)) ([61a2ede](https://github.com/0x67/polaris-trade/commit/61a2edeee488e7c6ffad2e604973e80a88ab2765))
* **exporter:** read otlp header values by secret name ([#145](https://github.com/0x67/polaris-trade/issues/145)) ([302933d](https://github.com/0x67/polaris-trade/commit/302933d86adb39a441e260654e2777162c7fe4da))


### Documentation

* **credentials:** document secret setup and hosting ([#159](https://github.com/0x67/polaris-trade/issues/159)) ([3e83db6](https://github.com/0x67/polaris-trade/commit/3e83db610d89043774e38331e2f49ce2a86a08be))

## [0.12.0](https://github.com/0x67/polaris-trade/compare/v0.11.0...v0.12.0) (2026-12-16)


### ⚠ BREAKING CHANGES

* **source-websocket:** send a keepalive on a timer ([#134](https://github.com/0x67/polaris-trade/issues/134))
* **source-websocket:** build each connect from a host plan ([#131](https://github.com/0x67/polaris-trade/issues/131))
* **source-websocket:** rename SubscribeMessage to ClientMessage ([#130](https://github.com/0x67/polaris-trade/issues/130))
* **soupbintcp:** take the caller's clock in SoupBinClient::start ([#129](https://github.com/0x67/polaris-trade/issues/129))

### Features

* **source-websocket:** add a keepalive timer ([#133](https://github.com/0x67/polaris-trade/issues/133)) ([6468ce3](https://github.com/0x67/polaris-trade/commit/6468ce39f27a02299d9c6e8d5fb71e5eb72bd97d))
* **source-websocket:** build each connect from a host plan ([#131](https://github.com/0x67/polaris-trade/issues/131)) ([f5af5ae](https://github.com/0x67/polaris-trade/commit/f5af5aec7fdf2d7e7b644528d7e967e27fc5f4be))
* **source-websocket:** let a host source add its own frames ([#135](https://github.com/0x67/polaris-trade/issues/135)) ([c708745](https://github.com/0x67/polaris-trade/commit/c708745bbf8785b2c58baf12af2ae7b1b68fd393))
* **source-websocket:** send a keepalive on a timer ([#134](https://github.com/0x67/polaris-trade/issues/134)) ([2ee5b90](https://github.com/0x67/polaris-trade/commit/2ee5b90341a40396b71880aeeaaf9edeaeec4a08))


### Bug fixes

* **soupbintcp:** take the caller's clock in SoupBinClient::start ([#129](https://github.com/0x67/polaris-trade/issues/129)) ([fe24a09](https://github.com/0x67/polaris-trade/commit/fe24a09bfdf4692580a767fe3abc54690018cd33))
* **source-websocket:** keep url query and userinfo out of logs ([#132](https://github.com/0x67/polaris-trade/issues/132)) ([648a94c](https://github.com/0x67/polaris-trade/commit/648a94c924cce10d9a2a8e610916eebbb8bcf7c7))


### Refactor

* **source-websocket:** convert a client message in one place ([#138](https://github.com/0x67/polaris-trade/issues/138)) ([aeb82bc](https://github.com/0x67/polaris-trade/commit/aeb82bc867a6163e963822e41ed0506bb6c66c9a))
* **source-websocket:** rename SubscribeMessage to ClientMessage ([#130](https://github.com/0x67/polaris-trade/issues/130)) ([e83d2b9](https://github.com/0x67/polaris-trade/commit/e83d2b99c2ec2dd98ca79a7d3760d0b001329396))


### Documentation

* **benchmarks:** publish the v0.11.0 comparison with four ITCH projects ([#127](https://github.com/0x67/polaris-trade/issues/127)) ([1f6806c](https://github.com/0x67/polaris-trade/commit/1f6806c1848cc4e35fa3a9353f7e4a051ae15cc7))


### CI

* **release:** skip the full matrix on the release pr and its merge ([#125](https://github.com/0x67/polaris-trade/issues/125)) ([28fe9ac](https://github.com/0x67/polaris-trade/commit/28fe9ac2b9c8751251296e90a5fe6d1f154d065f))
* **source-websocket:** check the crate alone without features ([#136](https://github.com/0x67/polaris-trade/issues/136)) ([2db469d](https://github.com/0x67/polaris-trade/commit/2db469d80f842f2a236f0abed1e6aaad5f025952))
* **tests:** stop running the test matrix on macos ([#123](https://github.com/0x67/polaris-trade/issues/123)) ([59ea6fd](https://github.com/0x67/polaris-trade/commit/59ea6fd8c3e83af00bb5ee997ce56b1e8398a6c6))
* **workflows:** cut the jobs each pull request push starts ([#126](https://github.com/0x67/polaris-trade/issues/126)) ([10622e9](https://github.com/0x67/polaris-trade/commit/10622e9ddb8d058e5a7c04777b4ca1b1432f5685))
* **workflows:** skip ci on markdown-only pull requests and run lat check ([#128](https://github.com/0x67/polaris-trade/issues/128)) ([059f1de](https://github.com/0x67/polaris-trade/commit/059f1de06dc34d03ad5745c961db26d931a43b4e))

## [0.11.0](https://github.com/0x67/polaris-trade/compare/v0.10.1...v0.11.0) (2026-12-15)


### ⚠ BREAKING CHANGES

* **datafeed:** run broker feeds and host sources as stream sources ([#119](https://github.com/0x67/polaris-trade/issues/119))
* **source-websocket:** add a feed contract link and connect headers ([#117](https://github.com/0x67/polaris-trade/issues/117))
* **nasdaq:** run nasdaq on the per-instrument book without an adapter order table ([#121](https://github.com/0x67/polaris-trade/issues/121))
* **datafeed:** pick the session book per venue and run adapter completion
* **plugin:** plugin ABI version 3 with a complete entry and an order-table field ([#113](https://github.com/0x67/polaris-trade/issues/113))
* **events:** open rtype band 0x50 for execution records ([#101](https://github.com/0x67/polaris-trade/issues/101))

### Features

* **datafeed:** pick the session book per venue and run adapter completion ([e1579b1](https://github.com/0x67/polaris-trade/commit/e1579b13caf87037627091e428fd1c75572a2976))
* **datafeed:** run broker feeds and host sources as stream sources ([#119](https://github.com/0x67/polaris-trade/issues/119)) ([4adb318](https://github.com/0x67/polaris-trade/commit/4adb31804ff0a9927c3e44283dda444955bb50bd))
* **events:** add the order event and order fill records ([#103](https://github.com/0x67/polaris-trade/issues/103)) ([f2e6a5b](https://github.com/0x67/polaris-trade/commit/f2e6a5b185bab496ca2339bae3ed057cf4e4f086))
* **events:** add the order request record and order id ([#102](https://github.com/0x67/polaris-trade/issues/102)) ([79139d0](https://github.com/0x67/polaris-trade/commit/79139d0d54c081d7726bbe91c878d499a0e56d31))
* **events:** add the partial-record marks a book fills in ([#106](https://github.com/0x67/polaris-trade/issues/106)) ([20bfbef](https://github.com/0x67/polaris-trade/commit/20bfbef1f0c89c660e1d5d335e246f0e87486207))
* **events:** add the risk decision and position records ([#104](https://github.com/0x67/polaris-trade/issues/104)) ([4c9becc](https://github.com/0x67/polaris-trade/commit/4c9beccfa29273f984aa2ae4b6d863e0aa42b46d))
* **events:** open rtype band 0x50 for execution records ([#101](https://github.com/0x67/polaris-trade/issues/101)) ([f1c4fa3](https://github.com/0x67/polaris-trade/commit/f1c4fa323ebdc66b636c44874a5187a50352ea5d))
* **orderbook:** add a book that keeps an order table per instrument ([#109](https://github.com/0x67/polaris-trade/issues/109)) ([aa99447](https://github.com/0x67/polaris-trade/commit/aa994474362ad845c52dba629afeebe974b53479))
* **orderbook:** add a book that keeps the venue's only order table ([#107](https://github.com/0x67/polaris-trade/issues/107)) ([fdf1e92](https://github.com/0x67/polaris-trade/commit/fdf1e924ed9cd8438a4f03cb35e9b6ce4d33fcce))
* **orderbook:** add an order index for code without a book ([#111](https://github.com/0x67/polaris-trade/issues/111)) ([ecd37ab](https://github.com/0x67/polaris-trade/commit/ecd37abec934bbc2de75f8799bbf9d08ae77757a))
* **pipeline:** add a contract case for frames fed without a sequence ([#115](https://github.com/0x67/polaris-trade/issues/115)) ([da3035e](https://github.com/0x67/polaris-trade/commit/da3035e323800e89bd41702dc77d91e06a2343bb))
* **pipeline:** let an adapter complete records after the book fills them ([#112](https://github.com/0x67/polaris-trade/issues/112)) ([3fcf6bc](https://github.com/0x67/polaris-trade/commit/3fcf6bcb932877e8a739f5eabaf521098ab55dc5))
* **plugin:** plugin ABI version 3 with a complete entry and an order-table field ([#113](https://github.com/0x67/polaris-trade/issues/113)) ([ac6c60b](https://github.com/0x67/polaris-trade/commit/ac6c60b7e22f5022097e189250a05801cea07039))
* **source-grpc:** add grpc links for the polaris feed contract ([#118](https://github.com/0x67/polaris-trade/issues/118)) ([a14e888](https://github.com/0x67/polaris-trade/commit/a14e88840e4101e73a4ac8602c7ef63d925666d1))
* **source-sequenced:** add the polaris feed contract and a sequenced source ([#116](https://github.com/0x67/polaris-trade/issues/116)) ([162465c](https://github.com/0x67/polaris-trade/commit/162465c5650da9e67feb5bb3a6792c287ca4f7ed))
* **source-websocket:** add a feed contract link and connect headers ([#117](https://github.com/0x67/polaris-trade/issues/117)) ([df7a7da](https://github.com/0x67/polaris-trade/commit/df7a7da39b66735de40429658d5ff5d317021cc4))


### Bug fixes

* **orderbook:** clear orders resting without a side on an instrument reset ([#108](https://github.com/0x67/polaris-trade/issues/108)) ([f7217fb](https://github.com/0x67/polaris-trade/commit/f7217fb472cd2a0a6105167d0f1aa8b810c13105))
* **plugin:** refuse an iteration table whose effective dates do not ascend ([#95](https://github.com/0x67/polaris-trade/issues/95)) ([eea6e2f](https://github.com/0x67/polaris-trade/commit/eea6e2f4f558981d66920a30dabef0cff3497a96))


### Performance

* **nasdaq:** run nasdaq on the per-instrument book without an adapter order table ([#121](https://github.com/0x67/polaris-trade/issues/121)) ([37845ce](https://github.com/0x67/polaris-trade/commit/37845ce4d3fcaa036a250f9da1ac1c5481a7682b))
* **nasdaq:** size the adapter's order table from order_capacity ([#99](https://github.com/0x67/polaris-trade/issues/99)) ([96c215c](https://github.com/0x67/polaris-trade/commit/96c215ce9edff0dcd39d9b28397e4b6daaec773d))


### Refactor

* **events:** move the record tests into their own file ([#100](https://github.com/0x67/polaris-trade/issues/100)) ([7c4388c](https://github.com/0x67/polaris-trade/commit/7c4388cb96c802733fa37e89400083921cf6b57f))


### Documentation

* **orderbook:** note the correctness rule for change-only derived views ([#98](https://github.com/0x67/polaris-trade/issues/98)) ([84e33cd](https://github.com/0x67/polaris-trade/commit/84e33cdbe6035a22156c5557651e3a64f1b45a97))
* **venue-common:** describe the iteration type in the readme ([#97](https://github.com/0x67/polaris-trade/issues/97)) ([2b74ade](https://github.com/0x67/polaris-trade/commit/2b74ade285683a69b7c8649975979f6667afa72f))


### CI

* **datafeed:** build the broker source features in the features job ([#122](https://github.com/0x67/polaris-trade/issues/122)) ([aa71893](https://github.com/0x67/polaris-trade/commit/aa7189381a84a45d245b122ae70fd196dc89b32f))

## [0.10.1](https://github.com/0x67/polaris-trade/compare/v0.10.0...v0.10.1) (2026-12-11)


### Bug fixes

* **codegen:** write consecutive field values as a range in the value check ([#93](https://github.com/0x67/polaris-trade/issues/93)) ([f916030](https://github.com/0x67/polaris-trade/commit/f91603000819bae5c88a0d9c0f5ff63d0c5ef095))

## [0.10.0](https://github.com/0x67/polaris-trade/compare/v0.9.0...v0.10.0) (2026-12-11)


### ⚠ BREAKING CHANGES

* **plugin:** carry the venue's iteration table across the plugin ABI ([#89](https://github.com/0x67/polaris-trade/issues/89))
* **datafeed:** add iterations and a kind check to the venue descriptor
* **mdc:** record the document iteration in header byte 14 ([#79](https://github.com/0x67/polaris-trade/issues/79))

### Features

* **codegen:** generate a view per layout and dispatch by iteration ([#90](https://github.com/0x67/polaris-trade/issues/90)) ([ee67d85](https://github.com/0x67/polaris-trade/commit/ee67d85c6da3ba121a049fab1b3eaedb20df5eaa))
* **codegen:** generate the check of which message types an iteration has ([#84](https://github.com/0x67/polaris-trade/issues/84)) ([1214c43](https://github.com/0x67/polaris-trade/commit/1214c43539b55bff4eae0e64dc74e85e76cb4848))
* **codegen:** generate the iteration table of each venue module ([#82](https://github.com/0x67/polaris-trade/issues/82)) ([620dc64](https://github.com/0x67/polaris-trade/commit/620dc6453c6c8875ab40d19f04261e11a49a9fe3))
* **codegen:** generate value constants and validity checks for fields ([#83](https://github.com/0x67/polaris-trade/issues/83)) ([f20e90e](https://github.com/0x67/polaris-trade/commit/f20e90ed302bf6a4667aef0d532b0794de8654bf))
* **codegen:** model iterations, kind ranges and field values in the schema ([#80](https://github.com/0x67/polaris-trade/issues/80)) ([558c3fd](https://github.com/0x67/polaris-trade/commit/558c3fd4f030c4f3f3f3c6e123c8899124a81fa1))
* **codegen:** model per-iteration layouts of a kind in the schema ([#81](https://github.com/0x67/polaris-trade/issues/81)) ([fecdd0c](https://github.com/0x67/polaris-trade/commit/fecdd0c7fc8d47a981fad5804175ab87dc8c7ab3))
* **datafeed:** add iterations and a kind check to the venue descriptor ([1630caa](https://github.com/0x67/polaris-trade/commit/1630caae407f68fa0f2e80bc337fe9020e00437a))
* **datafeed:** count frames whose message type is outside the iteration ([#88](https://github.com/0x67/polaris-trade/issues/88)) ([daf323a](https://github.com/0x67/polaris-trade/commit/daf323a369578e563b8ee833ce7cf4119d9cd408))
* **datafeed:** resolve the document iteration when a session starts ([#86](https://github.com/0x67/polaris-trade/issues/86)) ([d517ded](https://github.com/0x67/polaris-trade/commit/d517dedce6318dd0d49085a0840fdb961506f978))
* **datafeed:** stamp the resolved iteration into capture headers ([#87](https://github.com/0x67/polaris-trade/issues/87)) ([f2ead07](https://github.com/0x67/polaris-trade/commit/f2ead076ee9bf7f973307699964d2c28856118b3))
* **mdc:** record the document iteration in header byte 14 ([#79](https://github.com/0x67/polaris-trade/issues/79)) ([ac14874](https://github.com/0x67/polaris-trade/commit/ac14874b97b1a3bc5e0e8bad06918bb653ead1ef))
* **plugin:** carry the venue's iteration table across the plugin ABI ([#89](https://github.com/0x67/polaris-trade/issues/89)) ([2c9f71b](https://github.com/0x67/polaris-trade/commit/2c9f71b92ca5f115ac6267c12b77f906e1c98788))
* **venue-common:** add the iteration type for document revisions ([#78](https://github.com/0x67/polaris-trade/issues/78)) ([b1c95b2](https://github.com/0x67/polaris-trade/commit/b1c95b2d9089e47310cfb878a8028556aa092840))


### Documentation

* **codegen:** describe iterations and how to revise a schema ([#91](https://github.com/0x67/polaris-trade/issues/91)) ([ee0c5ef](https://github.com/0x67/polaris-trade/commit/ee0c5ef88da2d8ebede475c32f36ea4ef5c836df))
* **formats:** drop dbn from the mdc and replay package descriptions ([#76](https://github.com/0x67/polaris-trade/issues/76)) ([a92e8cf](https://github.com/0x67/polaris-trade/commit/a92e8cfb8110737c17643788d0ac0ed2616d3c32))

## [0.9.0](https://github.com/0x67/polaris-trade/compare/v0.8.1...v0.9.0) (2026-12-10)


### ⚠ BREAKING CHANGES

* **exporter:** move to observability v0.8.0 and add otlp push settings ([#74](https://github.com/0x67/polaris-trade/issues/74))
* **moldudp:** rename the wire module to codec ([#63](https://github.com/0x67/polaris-trade/issues/63))
* **soupbintcp:** rename the wire module to codec ([#62](https://github.com/0x67/polaris-trade/issues/62))
* **soupbintcp:** choose the compressed stream per session at run time ([#61](https://github.com/0x67/polaris-trade/issues/61))
* **exporter:** move the metrics exporter into a shared crate ([#47](https://github.com/0x67/polaris-trade/issues/47))

### Features

* **broadcast:** add the polaris-broadcast binary ([#59](https://github.com/0x67/polaris-trade/issues/59)) ([bcc06eb](https://github.com/0x67/polaris-trade/commit/bcc06eb356800e07088272e2ef88d7815c97d53e))
* **broadcast:** add the polaris-broadcast crate ([#48](https://github.com/0x67/polaris-trade/issues/48)) ([53b9973](https://github.com/0x67/polaris-trade/commit/53b9973cbac107eb4af2eebbe4ed9fe8ba80b024))
* **broadcast:** add the socket loop of the standalone server ([#58](https://github.com/0x67/polaris-trade/issues/58)) ([96d67d8](https://github.com/0x67/polaris-trade/commit/96d67d81359de067e07f6c62b918a7bd9e56dca1))
* **broadcast:** add the yaml config of the standalone server ([#57](https://github.com/0x67/polaris-trade/issues/57)) ([c86e133](https://github.com/0x67/polaris-trade/commit/c86e133f8bee7b24edec7090cf0fe054dfc0b4d8))
* **broadcast:** add the zlib stream toward clients ([#60](https://github.com/0x67/polaris-trade/issues/60)) ([f022810](https://github.com/0x67/polaris-trade/commit/f0228100b2de8a09073c89be93385c405b3377ce))
* **broadcast:** check downstream logins against local accounts ([#51](https://github.com/0x67/polaris-trade/issues/51)) ([5109000](https://github.com/0x67/polaris-trade/commit/5109000bd15a4c52a74310538215b48519f85720))
* **broadcast:** choose the client stream per account ([#68](https://github.com/0x67/polaris-trade/issues/68)) ([37f35fb](https://github.com/0x67/polaris-trade/commit/37f35fb4e4bea789f264c5a06022c3fa98973ab2))
* **broadcast:** fill the store from one upstream login ([#53](https://github.com/0x67/polaris-trade/issues/53)) ([54f7a0f](https://github.com/0x67/polaris-trade/commit/54f7a0fc8dfcbf89a72f6aa87adae53c5df45fc5))
* **broadcast:** record metrics and log connection events ([#56](https://github.com/0x67/polaris-trade/issues/56)) ([30d141c](https://github.com/0x67/polaris-trade/commit/30d141cde13724a858a6741e0dffc1d5d2b7fc02))
* **broadcast:** serve many clients from one store ([#54](https://github.com/0x67/polaris-trade/issues/54)) ([ad28b39](https://github.com/0x67/polaris-trade/commit/ad28b39ab71cf40cb29e9fcf988d525864936f12))
* **broadcast:** serve one downstream client from the store ([#52](https://github.com/0x67/polaris-trade/issues/52)) ([6c77596](https://github.com/0x67/polaris-trade/commit/6c77596e80815481ede008c5e62d89e3fd8e5201))
* **broadcast:** store an upstream session for replay from any sequence ([#49](https://github.com/0x67/polaris-trade/issues/49)) ([c2c206b](https://github.com/0x67/polaris-trade/commit/c2c206b8806b04128d1f61d4e8dca024f3da8a3f))
* **datafeed:** send otlp headers from env vars and resource attributes ([#44](https://github.com/0x67/polaris-trade/issues/44)) ([c46a798](https://github.com/0x67/polaris-trade/commit/c46a798fc31f013e265056d2ade16c507a2575aa))
* **exporter:** move to observability v0.8.0 and add otlp push settings ([#74](https://github.com/0x67/polaris-trade/issues/74)) ([9d04f8e](https://github.com/0x67/polaris-trade/commit/9d04f8ea2912c05e4884d3314e266ab9b04f6a59))
* **exporter:** send log lines to the otlp collector when asked ([#70](https://github.com/0x67/polaris-trade/issues/70)) ([2c8d60f](https://github.com/0x67/polaris-trade/commit/2c8d60f4a86f2f09d756435f3ca70d779b71edd5))
* **metrics:** give every metric a unit and a description ([#69](https://github.com/0x67/polaris-trade/issues/69)) ([06b54b7](https://github.com/0x67/polaris-trade/commit/06b54b74c8dfc2cf6e393b7be05104b8c2e6098b))
* **soupbintcp:** choose the compressed stream per session at run time ([#61](https://github.com/0x67/polaris-trade/issues/61)) ([f7ce917](https://github.com/0x67/polaris-trade/commit/f7ce91704c40ae492d0db9c48e97f1424b951199))
* **soupbintcp:** share packet encoders and login codec with servers ([#45](https://github.com/0x67/polaris-trade/issues/45)) ([b1834d4](https://github.com/0x67/polaris-trade/commit/b1834d4355137c56b0a09f4e8aa034ddad72d540))
* **transport-socket:** build tcp streams from accepted connections ([#46](https://github.com/0x67/polaris-trade/issues/46)) ([66bce4a](https://github.com/0x67/polaris-trade/commit/66bce4a0d9cad5a1fcb83c6aca48b91e7771d286))


### Bug fixes

* **datafeed:** log the error that ends a run before the exporter stops ([#71](https://github.com/0x67/polaris-trade/issues/71)) ([a4b57b6](https://github.com/0x67/polaris-trade/commit/a4b57b637c30ad0f79d1cde12bff360a3aa9da39))
* **deps:** bump serde_json to 1.0.157 for three advisories ([#75](https://github.com/0x67/polaris-trade/issues/75)) ([b051c07](https://github.com/0x67/polaris-trade/commit/b051c07a49d3afdd1f0c9d9e4a74893919647aaf))
* **workspace:** name packages by their current names in commands and comments ([#73](https://github.com/0x67/polaris-trade/issues/73)) ([c5d6cdd](https://github.com/0x67/polaris-trade/commit/c5d6cddb19cf4508fa5569db7ec7f2db5931f9ec))


### Refactor

* **binance:** rename the wire module to codec ([#64](https://github.com/0x67/polaris-trade/issues/64)) ([2180504](https://github.com/0x67/polaris-trade/commit/2180504f52d3da90b77b91b7c65403c2a9aa8667))
* **exporter:** move the metrics exporter into a shared crate ([#47](https://github.com/0x67/polaris-trade/issues/47)) ([36913aa](https://github.com/0x67/polaris-trade/commit/36913aa9f4a8cdd481112b00f8746a814b006a21))
* **hyperliquid:** rename the wire module to codec ([#65](https://github.com/0x67/polaris-trade/issues/65)) ([a7d8db5](https://github.com/0x67/polaris-trade/commit/a7d8db53302cbb71446d51391d9fa10efeb18190))
* **moldudp:** rename the wire module to codec ([#63](https://github.com/0x67/polaris-trade/issues/63)) ([aac17d4](https://github.com/0x67/polaris-trade/commit/aac17d45bc2fe0240bced9c68606b8425e228509))
* **soupbintcp:** rename the wire module to codec ([#62](https://github.com/0x67/polaris-trade/issues/62)) ([2ab1370](https://github.com/0x67/polaris-trade/commit/2ab13709777cd8e44e7acdfa2c7447de537b640d))


### Documentation

* **workspace:** rerun the itch comparison on v0.8.1 ([#42](https://github.com/0x67/polaris-trade/issues/42)) ([3300f8c](https://github.com/0x67/polaris-trade/commit/3300f8c69656679856b7d3aeb93c0d2e48c96ca9))
* **workspace:** split the readmes by kind and add crate readmes ([#72](https://github.com/0x67/polaris-trade/issues/72)) ([a7df3f0](https://github.com/0x67/polaris-trade/commit/a7df3f069ea3d17dd7b86c6ca44607d26e74341b))


### Tests

* **broadcast:** add a throughput bench for append, delivery and replay ([#55](https://github.com/0x67/polaris-trade/issues/55)) ([7f5b556](https://github.com/0x67/polaris-trade/commit/7f5b55697bcf512dec16bc52b8e8c27efed3c297))
* **broadcast:** cover a compressed exchange to a compressed client ([#66](https://github.com/0x67/polaris-trade/issues/66)) ([fe522cc](https://github.com/0x67/polaris-trade/commit/fe522cc35e526f363e489b5e27c45d73532dab8f))


### CI

* run macOS tests on pushes to main only ([#50](https://github.com/0x67/polaris-trade/issues/50)) ([f6373ae](https://github.com/0x67/polaris-trade/commit/f6373ae5014c8a83fc333ecfa0f22dadb5f842f3))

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
