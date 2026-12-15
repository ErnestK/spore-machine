# Changelog

All notable changes to this project are documented here.

Format based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versioning follows [semver](https://semver.org/) — `0.y.z` while the project is in initial development (semver §4: anything MAY change at any time).

## [Unreleased]

## [0.2.0-alpha.2] - 2026-12-15

Second part of 0.2.0: an active list and a passive graph instead of SWIM, a link journal for Chronicle, `sporeprint` as an event feed and the jelly render.

### Added

- `internal/activelist`: active list by rule v3 — ping every 5 s with a signed `is_neighbour` answer, 3 misses remove a neighbour, a search loop with `Befriend` and `force`, eviction, `AddChild` on a completed spawn. New RPCs `Ping` (new shape), `Befriend`, `Disconnect`, `PushLeaves`.
- `internal/passivegraph`: one signed leaf per node in bbolt bucket `graph`, 3-minute heartbeat, removal after 15 minutes without growth with a tombstone, sync by a version map inside `GossipRound` (`graph_versions`, `graph_leaves`, `graph_wanted`).
- `internal/linkjournal`: journal of link changes and tombstones; each metrics snapshot carries the entries since the previous one (`MetricsSnapshot.link_journal`, field 14).
- Node keys: norn and primogenitor create the child's UUID and Ed25519 key; the child gets `node.key` and `parent_leaf.pb` as files in its directory (one tar in Docker). A node without `node.key` does not start.
- Genesis `SpawnRules.active_threshold_percent` (default 60); primogenitor flag `--active-threshold-percent`.
- `chronicle`: `sporeprint.csv` is now an event feed `time_utc,event,node_id,peer_id,detail` built from all link journals; `gaps.txt` lists missing journal entries. sporebiome takes `gaps.txt` when present.
- `tools/growth-viz/jelly.js` (from the prototype) renders `sporeprint.csv` as an MP4 (and GIF with `--gif`); `README.md` and sample feeds in `samples/`.

- `metrics.csv` next to `sporeprint.csv` in `chronicle collect` and `chronicle export-sporeprint` (`--metrics-out`): every decrypted metrics snapshot as one row, oldest first, memory in MB. sporebiome takes it out of the Chronicle container with the other files.

### Removed

- SWIM (`internal/membership`, `PingIndirect`, `MemberState`), `known_peers` peer exchange, `members_alive/suspect/dead` in metrics, `metrics.csv` and Prometheus.
- `SpawnRules.max_children_per_node` and `max_generation_depth` (field numbers 4 and 1 reserved; a free active slot now limits children), node flags `--seed-contacts` and `--generation`, primogenitor flags `--max-children-per-node` and `--max-generation-depth`, scenario fields of the same names.
- `chronicle render-video`, `tools/growth-viz/render.js` and the old per-node `sporeprint.csv`.

### Fixed

- `memory_rss_bytes` on Linux was Maxrss in kB recorded as bytes (1024 times too small) and a peak; it is now the current VmRSS from `/proc/self/status`, in bytes. macOS still reports the peak Maxrss, in bytes.

## [0.2.0-alpha.1] - 2026-11-18

First part of 0.2.0: sporebiome, a Docker world built from a YAML scenario, with a one-shot Chronicle collecting run data. The neighbour list and graph are not in it yet.

### Added

- `cmd/sporebiome` and `internal/sporebiome/{scenario,machines,scheduler,spawnrpc}`: a test tool that creates the machines of one YAML scenario as Docker containers (a common network plus one network per zone), starts the first node through Primogenitor, runs the scenario's events (`stop_machine`, `partition` by cutting the common network) and hands out births through a FIFO queue of norns (gRPC service `Spawn`). Example scenario: `scenarios/stop-30-percent.yaml`.
- `internal/dockerctl`: thin wrapper over the Docker Engine SDK shared by sporebiome, norn and primogenitor (create/stop machines, networks, copy a file, start a command).
- `SpawnMode.DOCKER` in norn and primogenitor: a child is installed into a clean directory `/opt/spore/<uuid>` inside another machine's container. New node flag `--advertise-address` (machine name and port); new primogenitor flags `--spawn-mode`, `--machine`, `--biome-address`, `--active-list-size`.
- Genesis `SpawnRules`: `max_children_per_node`, `active_list_size`, `biome_address`.
- norn, with a biome: keeps one stream to the biome, stands in its queue, drops an offer whose deadline passed.
- `spawncontrol` tells norn to pause and resume (`SpawnSignal`) when the number of living children reaches or drops below N.
- sporebiome runs a one-shot Chronicle in its own container (`internal/sporebiome/collect`) on the scenario event `collect_chronicle` and always at the end of a run; the files (`chronicle.db`, `sporeprint.csv`, `chronicle.log`, or `error.txt`) go into a new run directory under `--results`. New flags `--chronicle-binary`, `--results`.
- `chronicle collect`: one pull from the node in the settings into an empty database, then `sporeprint.csv`, then exit; `--contact-timeout` (2s) bounds the wait for the node's first answer.
- Genesis `metrics_interval_seconds` (0 = 180): how often a node packs a metrics snapshot. Primogenitor flag `--metrics-interval-seconds`, scenario field `network.metrics_interval`.

### Changed

- sporebiome ends a run when the scenario's `duration` is over (or earlier on a signal), heals any cut, runs the final Chronicle collection and then removes the world; a failed final collection exits with a non-zero code.
- A scenario `name` may only have letters, digits, `_ . -` (it names the run directory); `network.metrics_interval` must be whole seconds, at least 1s.
- A failed final collection removes the world even with `--keep`.
- `stop_machine` kills the container with SIGKILL (`docker kill`) instead of stopping it.
- Chronicle subcommands: `run` is now `watch`, `export-csv` is now `export-sporeprint`, and the CSV is `sporeprint.csv` (was `growth.csv`).

- `internal/spawncontrol`: a node keeps up to N living children and tops up to N; the 15-minute pause after a batch is gone. A new child is counted as living until SWIM shows otherwise.
- `SpawnRules.max_children_per_batch` is renamed `max_children_per_node` (same field number); the primogenitor flag `--max-children-per-batch` is now `--max-children-per-node`.

### Removed

- `SpawnRules.batch_pause_seconds` (field 5 is reserved) and the primogenitor flag `--batch-pause-seconds`.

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
