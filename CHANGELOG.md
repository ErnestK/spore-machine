# Changelog

All notable changes to this project are documented here.

Format based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versioning follows [semver](https://semver.org/) — `0.y.z` while the project is in initial development (semver §4: anything MAY change at any time).

## [Unreleased]

### Added

- `tools/growth-viz`: Node.js tool (outside the Go build) that renders Chronicle's `growth.csv` as an animated top-down tree GIF — d3-hierarchy layout, canvas drawing, frames assembled with ffmpeg — plus `jelly-proto.js`, a prototype soft-body renderer for sporebiome scenarios (MP4 and GIF). Sample CSVs are in `tools/growth-viz/samples/`.

## [0.1.1] - 2026-10-26

### Fixed

- `internal/gossipsync`: a byte-identical resubmission of an already-executed command was re-executed again, instead of being recognized as already-known content. `storage.PutObject` now reports whether an object was actually new, and only new commands are dispatched for execution.
- `internal/ownersettings`: the owner's private key wasn't length-checked after base64 decoding — a corrupted key would panic deep inside the first signing call instead of failing clearly at startup.
- `internal/chronicle`: a single malformed row in a growth CSV aborted reading the entire file. It's now read row by row; a malformed row is skipped and logged, and the rest of the data is still used.
- `internal/spawncontrol`: a freshly spawned node's own address was missing from the `seed_contacts` it hands its own first child — a node with no known neighbors yet produced an empty contact list, so that child could never join the network. The swarm was effectively a set of isolated islands. The node's own address is now always included.
- `internal/norn`: a spawned child was never given `--parent-id`, because Norn didn't retain its own node identity. As a result, Chronicle's growth graph showed every node as an isolated dot, with no parent-child edges at all. Norn now receives and forwards its own identity as the child's `--parent-id`.

## [0.1.0] - 2026-09-22

Initial design and implementation:

- gRPC transport, SWIM membership, custom gossip + peer exchange.
- Content-addressed, immutable data objects; Merkle-tree sync (batched, level-by-level).
- Embedded storage (bbolt).
- Owner-signed commands and files; node-capture threat model.
- Self-replication (Norn), with a per-node spawn throttle after fixing an early uncontrolled-growth incident.
- Encrypted metrics, distributed via a second Merkle tree; Chronicle observer (Prometheus/Grafana export, growth/decay visualization).
- Full test suite (unit, integration, security/adversarial) and CI (golangci-lint, go vet, gofmt, `go test -race`).
