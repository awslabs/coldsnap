# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Add `--detect-holes` flag and `ZeroBlocks::OmitHoles` to omit only filesystem holes found with `FIEMAP` (falling back to `SEEK_DATA`/`SEEK_HOLE`), uploading explicitly written, zero-range and preallocated zero blocks; like `Omit`, it warns when EBS encrypts the snapshot

### Changed
- `ZeroBlocks` is now `#[non_exhaustive]` (breaking for exhaustive matches)
- Warn when `ZeroBlocks::Omit` is used for a snapshot that EBS encrypts, and document that omitted blocks read back as non-zero data on any encrypted volume created from the snapshot, including encrypted launches of unencrypted snapshots

### Fixed
- Reject `--omit-zero-blocks` / `ZeroBlocks::Omit` combined with `--parent-snapshot-id`; omitted blocks kept the parent snapshot's data instead of reading back as zeroes

## [0.12.0] - 2026-08-18

### Added
- Add --parent-snapshot-id flag for snapshot lineage [#467]

### Changed
- Update dependencies [#468]

## [0.11.0] - 2026-05-15
### Added
- Add exponential backoff to download block retries (thanks @jmiumv) [#451]
- Add configurable `--workers` flag for download (thanks @jmiumv) [#452]
- Add proper snafu error variants to upload (thanks @jmiumv) [#453]

### Changed
- Update dependencies [#454]

## [0.10.0] - 2026-04-28
### Added
- Add support for STS assume role via default credential provider chains [#422]
- Add resume capability for interrupted downloads (thanks @msolson) [#434]

### Fixed
- Fix indefinite hangs on non-EC2 network paths (thanks @nkk0) [#438]

### Changed
- Allow ISC and OpenSSL licenses in `deny.toml` [#439]
- Update dependencies [#423], [#425], [#427], [#428], [#429], [#430], [#431], [#432], [#435], [#436], [#440], [#441], [#445]

## [0.9.0] - 2025-10-07
### Added
- Add support for specifying KMS key for snapshot encryption [#403]
- Add support for credential-process method of AWS credential retrieval (thanks @ajrudzitis) [#415]

### Changed
- Update dependencies [#401], [#404], [#405], [#407], [#411], [#412], [#416], [#417]
- Limit permissions of GITHUB_TOKEN in actions [#414]

## [0.8.0] - 2025-07-23
### Changed
- (breaking) Include blocks of all zeroes by default [#396]
- Add user agent to API requests [#397]
- Update dependencies [#387], [#388], [#390], [#392], [#394]
- Fix clippy lints [#398]
- Update `deny.toml` to check Linux targets [#399]

## [0.7.0] - 2025-03-31
### Changed
- Update Dependencies [#364], [#365]
- Add custom tags support for snapshot upload (thanks @jshwrig) [#378]

## [0.6.3] - 2024-12-19
### Changed
- Dependency updates [#363]

## [0.6.2] - 2024-08-01
### Changed
- Dependency updates [#346]

## [0.6.1] - 2024-03-15
### Changed
- Dependency updates
- Improve performance of an atomic lock (thanks @wang384670111) [#309]

## [0.6.0] - 2023-08-22
### Security Fix
- Bump openssl from 0.10.48 to 0.10.55 [#257], [#271]
- Bump h2 from 0.3.15 to 0.3.20 [#257], [#271]
- Bump AWS SDK for Rust [#257]

### Changed
- Update other dependencies

## [0.5.1] - 2023-04-11
### Security Fix
- Bump openssl from 0.10.45 to 0.10.48 [#247]

### Changed
- Bump tokio from 1.25.0 to 1.26.0 [#239]

## [0.5.0] - 2023-03-08
### Changed
- Add debug logging to help with troubleshooting [#220]
- Remove minor/patch versions from Cargo.tomls [#237]
- Update dependencies

## ~~[0.4.3] - 2023-03-02~~
### ~~Changed~~
- ~~Add debug logging to help with troubleshooting [#220]~~
- ~~Remove minor/patch versions from Cargo.tomls [#237]~~
- ~~Update dependencies~~

⚠ This release was yanked and re-released as 0.5.0 due to breaking changes.

## [0.4.2] - 2022-10-03
### Changed
- Update dependencies [#197]

## [0.4.1] - 2022-08-12
### Changed
- Prevent integer overflows during offset calculations ([#186], thanks @okudajun!)
- Update dependencies

## [0.4.0] - 2022-07-26
### Changed
- Limited nix features ([#143], thanks @rtzoeller!)
- Removed Rusoto in favor of AWS SDK Rust [#145]
- Added support for files over 2^31 bytes ([#171], thanks @grahamc and @cole-c!)
- Update dependencies [#147], [#149], [#168], [#179]

## [0.3.3] - 2022-04-26
### Changed
- Add support for uploading from a block device.  [#92]
- Upgrade SNAFU.  ([#115], thanks, @shepmaster!)
- Unpin tokio.  [#129]
- Update dependencies.  [#91], [#94], [#97], [#98], [#99], [#102], [#103], [#105], [#106], [#109], [#111], [#112], [#114], [#115], [#116], [#117], [#118], [#119], [#123], [#124], [#127], [#130], [#131], [#132], [#134], [#135]

## [0.3.2] - 2021-07-30
### Changed
- Update dependencies.  [#61], [#63], [#64], [#66], [#67], [#73], [#77], [#82], [#87], [#88]
- Update docs to recommend installing with `--locked`.  [#79]
- Add license check to CI runner.  [#74]

## [0.3.1] - 2021-05-13
### Changed
- Add backoff-retry behavior to coldsnap uploads.  [#56]
- Update dependencies.  [#48], [#50], [#51], [#54], [#55], [#58], [#60]
- Fix clippy warnings for Rust 1.52.  [#57]

## [0.3.0] - 2021-02-25
### Breaking Changes
- Updated tokio to v1, this is a breaking change when using coldsnap as a library. [#39]

### Changed
- Fix an issue with download filepaths [#40]

## [0.2.0] - 2020-11-11
### Changed
- Added Cargo.toml features to switch between rusoto native-tls and rustls. [#18]

## [0.1.0] - 2020-08-05
### Added
- Everything!

[Unreleased]: https://github.com/awslabs/coldsnap/compare/v0.11.0...develop
[0.11.0]: https://github.com/awslabs/coldsnap/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/awslabs/coldsnap/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/awslabs/coldsnap/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/awslabs/coldsnap/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/awslabs/coldsnap/compare/v0.6.3...v0.7.0
[0.6.3]: https://github.com/awslabs/coldsnap/compare/v0.6.2...v0.6.3
[0.6.2]: https://github.com/awslabs/coldsnap/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/awslabs/coldsnap/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/awslabs/coldsnap/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/awslabs/coldsnap/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/awslabs/coldsnap/compare/v0.4.2...v0.5.0
[0.4.3]: https://github.com/awslabs/coldsnap/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/awslabs/coldsnap/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/awslabs/coldsnap/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/awslabs/coldsnap/compare/v0.3.3...v0.4.0
[0.3.3]: https://github.com/awslabs/coldsnap/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/awslabs/coldsnap/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/awslabs/coldsnap/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/awslabs/coldsnap/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/awslabs/coldsnap/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/awslabs/coldsnap/releases/tag/v0.1.0

[#18]: https://github.com/awslabs/coldsnap/pull/18
[#39]: https://github.com/awslabs/coldsnap/pull/39
[#40]: https://github.com/awslabs/coldsnap/pull/40
[#48]: https://github.com/awslabs/coldsnap/pull/48
[#50]: https://github.com/awslabs/coldsnap/pull/50
[#51]: https://github.com/awslabs/coldsnap/pull/51
[#54]: https://github.com/awslabs/coldsnap/pull/54
[#55]: https://github.com/awslabs/coldsnap/pull/55
[#56]: https://github.com/awslabs/coldsnap/pull/56
[#57]: https://github.com/awslabs/coldsnap/pull/57
[#58]: https://github.com/awslabs/coldsnap/pull/58
[#60]: https://github.com/awslabs/coldsnap/pull/60
[#61]: https://github.com/awslabs/coldsnap/pull/61
[#63]: https://github.com/awslabs/coldsnap/pull/63
[#64]: https://github.com/awslabs/coldsnap/pull/64
[#66]: https://github.com/awslabs/coldsnap/pull/66
[#67]: https://github.com/awslabs/coldsnap/pull/67
[#73]: https://github.com/awslabs/coldsnap/pull/73
[#74]: https://github.com/awslabs/coldsnap/pull/74
[#77]: https://github.com/awslabs/coldsnap/pull/77
[#79]: https://github.com/awslabs/coldsnap/pull/79
[#82]: https://github.com/awslabs/coldsnap/pull/82
[#87]: https://github.com/awslabs/coldsnap/pull/87
[#88]: https://github.com/awslabs/coldsnap/pull/88
[#91]: https://github.com/awslabs/coldsnap/pull/91
[#92]: https://github.com/awslabs/coldsnap/pull/92
[#94]: https://github.com/awslabs/coldsnap/pull/94
[#97]: https://github.com/awslabs/coldsnap/pull/97
[#98]: https://github.com/awslabs/coldsnap/pull/98
[#99]: https://github.com/awslabs/coldsnap/pull/99
[#102]: https://github.com/awslabs/coldsnap/pull/102
[#103]: https://github.com/awslabs/coldsnap/pull/103
[#105]: https://github.com/awslabs/coldsnap/pull/105
[#106]: https://github.com/awslabs/coldsnap/pull/106
[#109]: https://github.com/awslabs/coldsnap/pull/109
[#111]: https://github.com/awslabs/coldsnap/pull/111
[#112]: https://github.com/awslabs/coldsnap/pull/112
[#114]: https://github.com/awslabs/coldsnap/pull/114
[#115]: https://github.com/awslabs/coldsnap/pull/115
[#116]: https://github.com/awslabs/coldsnap/pull/116
[#117]: https://github.com/awslabs/coldsnap/pull/117
[#118]: https://github.com/awslabs/coldsnap/pull/118
[#119]: https://github.com/awslabs/coldsnap/pull/119
[#123]: https://github.com/awslabs/coldsnap/pull/123
[#124]: https://github.com/awslabs/coldsnap/pull/124
[#127]: https://github.com/awslabs/coldsnap/pull/127
[#129]: https://github.com/awslabs/coldsnap/pull/129
[#130]: https://github.com/awslabs/coldsnap/pull/130
[#131]: https://github.com/awslabs/coldsnap/pull/131
[#132]: https://github.com/awslabs/coldsnap/pull/132
[#134]: https://github.com/awslabs/coldsnap/pull/134
[#135]: https://github.com/awslabs/coldsnap/pull/135
[#143]: https://github.com/awslabs/coldsnap/pull/143
[#145]: https://github.com/awslabs/coldsnap/pull/145
[#147]: https://github.com/awslabs/coldsnap/pull/147
[#149]: https://github.com/awslabs/coldsnap/pull/149
[#168]: https://github.com/awslabs/coldsnap/pull/168
[#171]: https://github.com/awslabs/coldsnap/pull/171
[#179]: https://github.com/awslabs/coldsnap/pull/179
[#186]: https://github.com/awslabs/coldsnap/pull/186
[#197]: https://github.com/awslabs/coldsnap/pull/197
[#220]: https://github.com/awslabs/coldsnap/pull/220
[#237]: https://github.com/awslabs/coldsnap/pull/237
[#239]: https://github.com/awslabs/coldsnap/pull/239
[#247]: https://github.com/awslabs/coldsnap/pull/247
[#257]: https://github.com/awslabs/coldsnap/pull/257
[#271]: https://github.com/awslabs/coldsnap/pull/271
[#309]: https://github.com/awslabs/coldsnap/pull/309
[#346]: https://github.com/awslabs/coldsnap/pull/346
[#363]: https://github.com/awslabs/coldsnap/pull/363
[#364]: https://github.com/awslabs/coldsnap/pull/364
[#365]: https://github.com/awslabs/coldsnap/pull/365
[#378]: https://github.com/awslabs/coldsnap/pull/378
[#387]: https://github.com/awslabs/coldsnap/pull/387
[#388]: https://github.com/awslabs/coldsnap/pull/388
[#390]: https://github.com/awslabs/coldsnap/pull/390
[#392]: https://github.com/awslabs/coldsnap/pull/392
[#394]: https://github.com/awslabs/coldsnap/pull/394
[#396]: https://github.com/awslabs/coldsnap/pull/396
[#397]: https://github.com/awslabs/coldsnap/pull/397
[#398]: https://github.com/awslabs/coldsnap/pull/398
[#399]: https://github.com/awslabs/coldsnap/pull/399
[#401]: https://github.com/awslabs/coldsnap/pull/401
[#403]: https://github.com/awslabs/coldsnap/pull/403
[#404]: https://github.com/awslabs/coldsnap/pull/404
[#405]: https://github.com/awslabs/coldsnap/pull/405
[#407]: https://github.com/awslabs/coldsnap/pull/407
[#411]: https://github.com/awslabs/coldsnap/pull/411
[#412]: https://github.com/awslabs/coldsnap/pull/412
[#414]: https://github.com/awslabs/coldsnap/pull/414
[#415]: https://github.com/awslabs/coldsnap/pull/415
[#416]: https://github.com/awslabs/coldsnap/pull/416
[#417]: https://github.com/awslabs/coldsnap/pull/417
[#422]: https://github.com/awslabs/coldsnap/pull/422
[#423]: https://github.com/awslabs/coldsnap/pull/423
[#425]: https://github.com/awslabs/coldsnap/pull/425
[#427]: https://github.com/awslabs/coldsnap/pull/427
[#428]: https://github.com/awslabs/coldsnap/pull/428
[#429]: https://github.com/awslabs/coldsnap/pull/429
[#430]: https://github.com/awslabs/coldsnap/pull/430
[#431]: https://github.com/awslabs/coldsnap/pull/431
[#432]: https://github.com/awslabs/coldsnap/pull/432
[#434]: https://github.com/awslabs/coldsnap/pull/434
[#435]: https://github.com/awslabs/coldsnap/pull/435
[#436]: https://github.com/awslabs/coldsnap/pull/436
[#438]: https://github.com/awslabs/coldsnap/pull/438
[#439]: https://github.com/awslabs/coldsnap/pull/439
[#440]: https://github.com/awslabs/coldsnap/pull/440
[#441]: https://github.com/awslabs/coldsnap/pull/441
[#445]: https://github.com/awslabs/coldsnap/pull/445
[#451]: https://github.com/awslabs/coldsnap/pull/451
[#452]: https://github.com/awslabs/coldsnap/pull/452
[#453]: https://github.com/awslabs/coldsnap/pull/453
[#454]: https://github.com/awslabs/coldsnap/pull/454
[#467]: https://github.com/awslabs/coldsnap/pull/467
[#468]: https://github.com/awslabs/coldsnap/pull/468
