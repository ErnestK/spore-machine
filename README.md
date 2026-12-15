# SporeMachine

![SporeMachine](docs/banner.png)

A self-replicating, coordinator-free peer-to-peer swarm, written in Go.

Nodes exchange data and commands with each other over gossip, without a central coordinator, and can spawn new nodes over time — the swarm grows on its own, within limits the owner controls. Current version: `v0.1.1`.

## Overview

The unit of data in the network is a `data` object: either a file or a bash command. Objects are immutable and content-addressed — identified by the hash of their own content, never by an externally assigned ID.

- **Node** — the core module of the network: stores and serves data objects, keeps an active list of neighbours and a passive graph of the network, gossips, verifies and executes received commands, and collects/distributes metrics. Nodes are peers — there is no coordinator and no leader election.
- **Norn** — not a separate process, but a goroutine inside each node's own process, responsible for proposing and launching new node instances (the network's self-replication mechanism).
- **Primogenitor** — the owner's one-shot entry point into the network: launches the first node and submits signed files/commands through any reachable node afterward. It is external to the node network and does not control nodes directly.
- **Chronicle** — an independent observer process: pulls only metrics (never data) from any reachable node, decrypts them, and exposes/exports them (Prometheus/Grafana, or a growth-visualization video).
- **Genesis** — not a process, but a configuration blob (network ID, owner's public key, metrics-encryption public key, spawn rules) that Primogenitor hands to the first node, and that every subsequently spawned node inherits unchanged.

## Architecture

```mermaid
flowchart TB
    Primo["Primogenitor<br/>(owner, private key)"]
    subgraph NET["Node network (no coordinator)"]
        subgraph N1G["Node 1"]
            N1["Node"]
            Norn1["norn<br/>(in-process goroutine)"]
        end
        N2["Node"]
        N3["Node"]
        N1 <-->|"active neighbours: ping + exchange round (root hashes + graph version map)"| N2
        N2 <-->|"active neighbours: ping + exchange round (root hashes + graph version map)"| N3
        N1 <-->|"active neighbours: ping + exchange round (root hashes + graph version map)"| N3
    end
    NewNode["New node"]
    Chronicle["Chronicle<br/>(metrics observer)"]

    Primo -->|"signed command/file — the node itself verifies and decides"| N1
    Norn1 -.->|"spawn proposal (in-memory channel)"| N1
    Norn1 -->|"launches on approval"| NewNode
    NewNode -->|"starts with its parent as neighbour, finds more via the passive graph"| N2
    Chronicle -->|"requests encrypted metrics only"| N3
```

The arrow from Primogenitor to a node is a signed message the node itself verifies and decides whether to act on — not direct control over the node's process.

### Data and command flow

1. The owner signs a command (or prepares a file); Primogenitor submits it to the network through any reachable node.
2. The object propagates like any other data object: nodes periodically exchange the root hash of their local Merkle tree (not a list of IDs) in the same round as peer exchange; a hash mismatch triggers a batched, level-by-level Merkle walk to fetch what's missing.
3. Differences are merged as a grow-only set: missing immutable objects are simply added — there is nothing to conflict, since content is never modified after creation.
4. Any node that receives a validly signed command executes it independently — execution is not limited to one node or a designated subset; every node the command reaches runs it.
5. Node termination is a special case: a signed "terminate" message is not content-addressed and does not go through gossip — it's relayed directly to every active neighbour, each of which forwards it further before shutting itself down.

### Self-replication

Norn proposes a new node to its own node; the node agrees while its active list has a free slot (a child is an ordinary active neighbour). On approval, Norn creates the child's UUID and Ed25519 key pair, records the child's unsigned birth leaf in its own passive graph, and launches the child with `Genesis` in flags and two files in its working directory: `node.key` (the private key) and `parent_leaf.pb` (the parent's signed leaf). The child starts with its parent as its only neighbour, publishes its own signed leaf, and looks for more neighbours in the passive graph; there is no separate join procedure.

### Active list and passive graph

Each node keeps a small active list (default 5) by rule v3: below 60% of it the node searches the passive graph for neighbours ("befriend?"), and after asking 60% of all known leaves it sends a "force" request that must be accepted. Neighbours are pinged every 5 s; 3 misses remove one. The passive graph holds one signed leaf per known node (address, public key, active links), synced with every active neighbour in the 30 s exchange round by a `node_id -> version` map. A leaf grows with every change and every 3-minute heartbeat; a leaf that has not grown for 15 minutes is removed and gets a tombstone. Every link change and tombstone goes into a link journal that travels to Chronicle inside the metrics snapshots.

### Metrics and observability

Every node collects a small set of baseline metrics about itself (process resources, command/exec stats, storage size, sync volume, and the link journal since the previous snapshot), periodically packages them into an encrypted snapshot, and distributes that snapshot through a second, independent Merkle tree using the same gossip mechanism as data. Any node can hold a copy of that tree, but only the holder of the corresponding private key (Primogenitor or Chronicle) can decrypt the snapshots inside it. Chronicle pulls that tree from any reachable node and exposes it via Prometheus/Grafana, or exports `sporeprint.csv`, an event feed (`born`, `link_up`, `link_down`, `died`) built from all link journals, which `tools/growth-viz/jelly.js` renders as a "jelly" video.

## Concurrency and guarantees

- No SWIM: liveness of neighbours is a direct ping with a signed answer; the rest of the network is known only through the passive graph.
- Every node independently gossips with all of its active neighbours every 30 s; nothing is centrally scheduled.
- A Merkle walk uses a consistent snapshot of the tree for the duration of one walk, even if the local object set changes concurrently.
- Data convergence is only guaranteed among currently reachable nodes, after a sync has actually completed, and only in the absence of new additions in the meantime — not at an arbitrary point in time.

## Security model

- Commands and files are signed with the owner's private key; that key exists only inside Primogenitor and is never transmitted over the network. Every node holds the public key and independently verifies signatures before acting.
- Threat model: capturing any single node is treated as normal, not exceptional — a captured node exposes everything physically stored on it (files, commands, metrics, its passive graph and its own private node key) except the owner's private key, which is never present on a node in the first place. Content is deliberately *not* encrypted at the node-storage level, since that wouldn't protect against this exact scenario (the attacker who captured the node can already read whatever it can read).
- Metrics are the one exception to "everything is exposed on capture": they're encrypted with a separate keypair (public half distributed to every node via `Genesis`, private half held only by Primogenitor/Chronicle), so a captured node's view of *other* nodes' metrics (learned via gossip) stays opaque. A captured node's *own* current metrics are still exposed, since it necessarily holds them in plaintext to produce them.
- Metrics objects are checked for content integrity (hash match) but are not signed the way commands/files are — there is currently no mechanism to prove which node actually produced a given metrics snapshot.

## Known limitations

This is an early-stage project; several things are explicitly unresolved rather than silently assumed:

- No transport-layer encryption between nodes yet (gRPC runs over an insecure channel).
- No proof of authorship for metrics snapshots (see security model above).
- The metrics Merkle tree grows without bound — no expiry/epoch mechanism yet.
- Command execution results aren't recorded or reported anywhere.
- No chunked storage for files too large to fit on one node.
- The exact moment a node is considered "dead" for visualization/reporting purposes isn't fully pinned down.

## Getting started

Requires Go 1.26+.

```sh
go build ./...
```

1. **Generate the owner's keys** (once per network):

   ```sh
   go run ./cmd/keygen --network-id my-network --out primogenitor-settings.yaml
   ```

2. **Start the first node** via Primogenitor:

   ```sh
   go run ./cmd/primogenitor start \
     --settings primogenitor-settings.yaml \
     --node-binary /path/to/built/node/binary \
     --port 17000
   ```

   `start` creates the first node's UUID and key (`spore/<uuid>/node.key`) and runs it there. Without a biome growth is unbounded (only the active list size limits children per node), so keep `--spawn-interval-seconds` large and use this mode for short manual checks only.

3. **Submit a file or a signed command** to the running network:

   ```sh
   go run ./cmd/primogenitor submit-file --settings primogenitor-settings.yaml ./some-file
   go run ./cmd/primogenitor submit-command --settings primogenitor-settings.yaml "echo hello from the swarm"
   ```

4. **Terminate the whole network:**

   ```sh
   go run ./cmd/primogenitor terminate --settings primogenitor-settings.yaml
   ```

5. **Observe metrics with Chronicle** (needs its own settings file with the node address and the metrics private key):

   ```sh
   go run ./cmd/chronicle watch --settings chronicle-settings.yaml
   # or, from a previously exported CSV:
   go run ./cmd/chronicle export-sporeprint --settings chronicle-settings.yaml --out sporeprint.csv --metrics-out metrics.csv
   # render the jelly video (see tools/growth-viz/README.md):
   node tools/growth-viz/jelly.js sporeprint.csv out/
   ```

`cmd/node` is the node binary itself — normally launched by Primogenitor or by a parent node's `norn`, not run by hand.

## Development

```sh
make check   # gofmt, go vet, golangci-lint, build, go test -race
```

Requires [`golangci-lint`](https://golangci-lint.run/) installed locally; CI (`.github/workflows/ci.yml`) runs the same checks on every push/PR.

## Changelog

See [CHANGELOG.md](CHANGELOG.md).

## License

MIT — see [LICENSE](LICENSE).
