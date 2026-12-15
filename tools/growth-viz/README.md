# growth-viz: jelly renderer

`jelly.js` turns a SporeMachine run into a video. It reads the run's
`sporeprint.csv` (the event feed of births, links and deaths) and draws the
network as a "jelly" graph in the spirit of World of Goo. Nodes are soft bodies
on springs. Each event kicks the graph, and the graph then wobbles back to rest.

The tool is separate from Chronicle. Chronicle collects the data and this tool
draws it. You can re-render a finished run with a different time compression in
seconds, without running the network again.

## Install

```
cd tools/growth-viz
npm install
```

You also need `ffmpeg` in your `PATH` (for example, `brew install ffmpeg`).

## Run

```
node jelly.js <sporeprint.csv> <outDir> [--video-seconds 60] [--seed 7] [--gif]
```

| Flag | Default | Meaning |
|---|---|---|
| `--video-seconds N` | `60` | Video length for the whole run. Time compression = run span / N (for example, a 30-minute run becomes 60 s). About 3 s of tail is added after the last event so the last kick can settle. |
| `--seed N` | `7` | Layout seed. The same file with the same seed gives the same picture. |
| `--gif` | off | Also write `jelly.gif` (800 px wide, 20 fps, looping) next to the MP4. |

Output:

- `<outDir>/jelly.mp4`: 1280x720, 60 fps, H.264 (`yuv420p`, CRF 17).
- `<outDir>/jelly.gif`: written only with `--gif`.

The tool exits with an error and writes no video when the file is empty or has
no `born` event. It skips rows it cannot use and prints a warning to stderr for
each one. Examples: a `born` for a node that is already alive, or a `link_up`
whose node is not on screen.

## Input: sporeprint.csv

The file comes from Chronicle's `export-sporeprint` command, or from `collect`
during a run. It has one row per event:

```
time_utc,event,node_id,peer_id,detail
2026-12-14T10:20:18Z,born,23b8c1e9-…,bdd640fb-…,
2026-12-14T10:20:18Z,link_up,23b8c1e9-…,bdd640fb-…,birth
```

| Column | Meaning |
|---|---|
| `time_utc` | RFC 3339 UTC time of the event. |
| `event` | One of `born`, `link_up`, `link_down`, `died`. |
| `node_id` | Node UUID. For `link_*` events, it is the node whose journal record produced the event. |
| `peer_id` | For `born`: the parent, or empty (first node, or a node coming back to life). For `link_*`: the other node. For `died`: empty. |
| `detail` | Reason for `link_*` events (`birth`, `friend_accepted`, `ping_timeout`, …). The tool does not draw this column. |

How events are drawn:

- Events are sorted by time. At equal time, `born` comes before `link_up`.
- Run time maps to video time linearly. Quiet stretches are not cut.
- `born` with a live parent: the node emerges from inside the parent. The strand
  appears with the matching `link_up`.
- `born` with no parent, or with a parent that is no longer on screen: the node
  appears near the centre of mass, at a seeded offset.
- `link_up`: a strand grows between the two nodes over 0.8 s.
- `link_down`: the strand retracts. If there is no such strand, nothing happens.
- `died`: the node pops, and all its strands retract, even if no `link_down`
  arrives for them.
- A node left with no strands is still alive. It gets a "lost all links"
  caption and drifts away from the graph.
- The top-left corner shows a run clock (`mm:ss` since the first event) and the
  top-right corner shows `nodes alive: N`. The bottom caption shows the last
  event and names each node by the first 4 characters of its UUID.
- All nodes have the same size. The size is chosen from the largest number of
  nodes alive at once, so that all of them fit in the frame.

## Samples

`samples/` holds two small hand-written sporeprint files. Each one reproduces a
scenario from the original prototype:

- `one-dies.sporeprint.csv`: five nodes grow from one, then one of them dies.
- `children-link-parent-dies.sporeprint.csv`: four children of one parent link
  to each other, then the parent dies. Three children stay connected. The fourth
  child was linked only to the parent, so it gets "lost all links" and drifts
  off.

To check the renderer without a real run:

```
node jelly.js samples/one-dies.sporeprint.csv /tmp/jelly-one
node jelly.js samples/children-link-parent-dies.sporeprint.csv /tmp/jelly-children --video-seconds 20 --gif
```

Then open `jelly.mp4` (and `jelly.gif`) in the output folder.

## Planned, not drawn

The prototype also drew two things that `sporeprint.csv` does not carry yet.
They will come back when the biome starts reporting them:

- **Machine classes** (`small`, `mid`, `big`): the class sets the node's size,
  and the class name is written inside the circle.
- **Pressure** on a node (for example, an antivirus squeezing it): a saw-tooth
  rim of dark red teeth grows around the node and "chews".

To see how both of them looked and how they were built, see `jelly-proto.js` at
tag `v0.2.0-alpha.1`:

```
git show v0.2.0-alpha.1:tools/growth-viz/jelly-proto.js
```
