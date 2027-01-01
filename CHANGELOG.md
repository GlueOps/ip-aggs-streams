# Changelog

## [0.2.1](https://github.com/GlueOps/ip-aggs-streams/compare/v0.2.0...v0.2.1) (2027-01-01)


### Documentation

* say that releases are immutable ([#25](https://github.com/GlueOps/ip-aggs-streams/issues/25)) ([64075cc](https://github.com/GlueOps/ip-aggs-streams/commit/64075cc40f6b9c6b419d10067bf214d69509a74f))

## [0.2.0](https://github.com/GlueOps/ip-aggs-streams/compare/v0.1.2...v0.2.0) (2027-01-01)


### ⚠ BREAKING CHANGES

* rewrite the app in Go ([#24](https://github.com/GlueOps/ip-aggs-streams/issues/24))

### Features

* rewrite the app in Go ([#24](https://github.com/GlueOps/ip-aggs-streams/issues/24)) ([a18853d](https://github.com/GlueOps/ip-aggs-streams/commit/a18853d2e5ab604265381da660fc368b86700bc1))


### Documentation

* drop the nginx note from the Top IPs table ([#22](https://github.com/GlueOps/ip-aggs-streams/issues/22)) ([ef29357](https://github.com/GlueOps/ip-aggs-streams/commit/ef2935734a20422382a9fccb87ac067a4d1d014e))
* explain the limits of the Top IPs table ([#20](https://github.com/GlueOps/ip-aggs-streams/issues/20)) ([0b134a2](https://github.com/GlueOps/ip-aggs-streams/commit/0b134a2a23f5526b31ce4dcf2fc8eab95109c37a))

## [0.1.2](https://github.com/GlueOps/ip-aggs-streams/compare/v0.1.1...v0.1.2) (2026-12-28)


### Bug Fixes

* **deps:** update Spring Boot to 4.2.1 and the other libraries, pin the base images ([#18](https://github.com/GlueOps/ip-aggs-streams/issues/18)) ([b8efa7b](https://github.com/GlueOps/ip-aggs-streams/commit/b8efa7b6b89e042427e9b420b0e4082e5f006e96))

## [0.1.1](https://github.com/GlueOps/ip-aggs-streams/compare/v0.1.0...v0.1.1) (2026-12-27)


### Continuous Integration

* publish a test image for every branch push, never replace a release ([#16](https://github.com/GlueOps/ip-aggs-streams/issues/16)) ([8b633c2](https://github.com/GlueOps/ip-aggs-streams/commit/8b633c2a7522b364ef77648ef4e4d63e2374a8cf))

## 0.1.0 (2026-12-27)


### Bug Fixes

* crash on start once the window holds counts (failed to initialize processor count-rolling-window) ([#12](https://github.com/GlueOps/ip-aggs-streams/issues/12)) ([6ae30dd](https://github.com/GlueOps/ip-aggs-streams/commit/6ae30dd3eaa6eb733b4e518e8f31599ba92a033a))


### Continuous Integration

* publish the image to GHCR and cut releases with release-please ([#2](https://github.com/GlueOps/ip-aggs-streams/issues/2)) ([59fdb9b](https://github.com/GlueOps/ip-aggs-streams/commit/59fdb9b184778aa2eec86b67ffafdf51e9fe474d))
