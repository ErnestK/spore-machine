package chronicle

import (
	"cmp"
	"encoding/csv"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/cryptoutil"
	"sporemachine/internal/sporepb"
	"sporemachine/internal/storage"
)

// ReadSnapshots decrypts every metrics object currently in store.
func ReadSnapshots(store *storage.Store, pub, priv [32]byte) ([]*sporepb.MetricsSnapshot, error) {
	var out []*sporepb.MetricsSnapshot
	for group := range 256 {
		ids, err := store.LeafGroupIDs(storage.TreeMetrics, byte(group))
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			obj, err := store.GetObject(storage.TreeMetrics, id)
			if err != nil || obj == nil {
				continue
			}
			plaintext, err := cryptoutil.DecryptMetrics(pub, priv, obj.GetContent())
			if err != nil {
				continue
			}
			var snap sporepb.MetricsSnapshot
			if err := proto.Unmarshal(plaintext, &snap); err != nil {
				continue
			}
			out = append(out, &snap)
		}
	}
	return out, nil
}

// WriteMetricsCSV writes metrics.csv: every decrypted snapshot as one row,
// oldest snapshot first. Memory is in MB with one decimal; command and
// storage stats are left out.
func WriteMetricsCSV(snapshots []*sporepb.MetricsSnapshot, outPath string) error {
	rows := slices.Clone(snapshots)
	slices.SortStableFunc(rows, func(a, b *sporepb.MetricsSnapshot) int {
		if c := cmp.Compare(a.GetTimestampUnix(), b.GetTimestampUnix()); c != 0 {
			return c
		}
		return cmp.Compare(a.GetNodeId(), b.GetNodeId())
	})
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if err := w.Write([]string{
		"snapshot_at_utc", "node_id", "cpu_percent", "memory_rss_mb", "goroutines",
		"merkle_rounds", "merkle_objects_synced", "merkle_bytes_synced",
	}); err != nil {
		return err
	}
	for _, s := range rows {
		ms := s.GetMerkleSync()
		if err := w.Write([]string{
			time.Unix(s.GetTimestampUnix(), 0).UTC().Format(time.RFC3339),
			s.GetNodeId(),
			strconv.FormatFloat(s.GetCpuPercent(), 'f', 2, 64),
			strconv.FormatFloat(float64(s.GetMemoryRssBytes())/(1<<20), 'f', 1, 64),
			strconv.FormatInt(s.GetGoroutines(), 10),
			strconv.FormatInt(ms.GetRounds(), 10),
			strconv.FormatInt(ms.GetObjectsSynced(), 10),
			strconv.FormatInt(ms.GetBytesSynced(), 10),
		}); err != nil {
			return err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	return f.Close()
}

// Sporeprint event names.
const (
	EventBorn     = "born"
	EventLinkUp   = "link_up"
	EventLinkDown = "link_down"
	EventDied     = "died"
)

// GapsFileName is written next to sporeprint.csv when some node's journal
// has holes in seq.
const GapsFileName = "gaps.txt"

// SporeprintEvent is one row of sporeprint.csv.
type SporeprintEvent struct {
	Time   time.Time
	Event  string // born | link_up | link_down | died
	NodeID string // for link_*: the node whose journal entry produced the event
	PeerID string // born: parent or empty; link_*: the other node; died: empty
	Detail string // link_*: reason; born / died: empty
}

// SeqGap is a run of seq numbers missing from one node's journal: the
// snapshot carrying them never reached the polled node.
type SeqGap struct {
	NodeID   string
	From, To int64 // inclusive
}

// journalItem is one entry of a node's merged input list: its birth metric
// (entry == nil) or a journal entry. Each node's list is birth first, then
// journal entries in ascending seq.
type journalItem struct {
	time  time.Time
	node  string
	entry *sporepb.LinkJournalEntry
}

type nodeBirth struct {
	at     time.Time
	parent string
}

// BuildSporeprint turns decrypted snapshots into the sporeprint event feed:
// births, deaths and link changes, merged from every node's link journal.
// It also returns the holes found in each node's seq numbering; the build
// goes on regardless.
func BuildSporeprint(snapshots []*sporepb.MetricsSnapshot) ([]SporeprintEvent, []SeqGap) {
	births := make(map[string]nodeBirth)
	journals := make(map[string]map[int64]*sporepb.LinkJournalEntry)
	for _, s := range snapshots {
		id := s.GetNodeId()
		if id == "" {
			continue
		}
		if _, ok := births[id]; !ok && s.GetCreatedAtUtc() != "" {
			at, err := time.Parse(time.RFC3339Nano, s.GetCreatedAtUtc())
			if err != nil {
				log.Printf("chronicle: sporeprint: node %s: bad created_at_utc %q: %v", id, s.GetCreatedAtUtc(), err)
			} else {
				births[id] = nodeBirth{at: at.UTC(), parent: s.GetParentId()}
			}
		}
		for _, e := range s.GetLinkJournal() {
			if journals[id] == nil {
				journals[id] = make(map[int64]*sporepb.LinkJournalEntry)
			}
			if _, dup := journals[id][e.GetSeq()]; !dup {
				journals[id][e.GetSeq()] = e
			}
		}
	}

	// Per-node lists: birth first, then the journal in ascending seq.
	nodeSet := make(map[string]bool)
	for id := range births {
		nodeSet[id] = true
	}
	for id := range journals {
		nodeSet[id] = true
	}
	nodes := slices.Sorted(maps.Keys(nodeSet))

	var gaps []SeqGap
	lists := make([][]journalItem, 0, len(nodes))
	for _, id := range nodes {
		var list []journalItem
		if b, ok := births[id]; ok {
			list = append(list, journalItem{time: b.at, node: id})
		}
		seqs := slices.Sorted(maps.Keys(journals[id]))
		next := int64(1) // linkjournal numbers entries from 1
		for _, seq := range seqs {
			if seq > next {
				gaps = append(gaps, SeqGap{NodeID: id, From: next, To: seq - 1})
				log.Printf("chronicle: sporeprint: node %s: journal seq %d..%d missing", id, next, seq-1)
			}
			next = seq + 1
			e := journals[id][seq]
			at, err := time.Parse(time.RFC3339Nano, e.GetTimeUtc())
			if err != nil {
				log.Printf("chronicle: sporeprint: node %s seq %d: bad time_utc %q, entry skipped: %v", id, seq, e.GetTimeUtc(), err)
				continue
			}
			list = append(list, journalItem{time: at.UTC(), node: id, entry: e})
		}
		if len(list) > 0 {
			lists = append(lists, list)
		}
	}

	b := newFeedBuilder(births)
	for _, it := range mergeByTime(lists) {
		b.apply(it)
	}
	slices.SortStableFunc(b.events, func(x, y SporeprintEvent) int { return x.Time.Compare(y.Time) })
	return b.events, gaps
}

// mergeByTime is a k-way merge by time over per-node lists that are already
// in seq order: one stream ordered by time, while each node's items keep
// their own order even if that node's clock jumped back. Ties go to the
// list that comes first (lists are sorted by node_id).
func mergeByTime(lists [][]journalItem) []journalItem {
	var out []journalItem
	heads := make([]int, len(lists))
	for {
		best := -1
		for i, l := range lists {
			if heads[i] >= len(l) {
				continue
			}
			if best < 0 || l[heads[i]].time.Before(lists[best][heads[best]].time) {
				best = i
			}
		}
		if best < 0 {
			return out
		}
		out = append(out, lists[best][heads[best]])
		heads[best]++
	}
}

type nodeState int

const (
	stateUnborn nodeState = iota
	stateAlive
	stateDead
)

type pairKey struct{ a, b string } // a < b

// pairState holds each side's latest +/− and whether the link is up.
type pairState struct {
	plusA, plusB bool
	link         bool
}

type feedBuilder struct {
	births map[string]nodeBirth
	nodes  map[string]nodeState
	pairs  map[pairKey]*pairState
	events []SporeprintEvent
}

func newFeedBuilder(births map[string]nodeBirth) *feedBuilder {
	return &feedBuilder{
		births: births,
		nodes:  make(map[string]nodeState),
		pairs:  make(map[pairKey]*pairState),
	}
}

func (b *feedBuilder) emit(at time.Time, event, node, peer, detail string) {
	b.events = append(b.events, SporeprintEvent{Time: at, Event: event, NodeID: node, PeerID: peer, Detail: detail})
}

// side returns the pair state and pointers to X's and Y's side flags.
func (b *feedBuilder) side(x, y string) (st *pairState, sideX, sideY *bool) {
	k := pairKey{x, y}
	if y < x {
		k = pairKey{y, x}
	}
	st = b.pairs[k]
	if st == nil {
		st = &pairState{}
		b.pairs[k] = st
	}
	if x == k.a {
		return st, &st.plusA, &st.plusB
	}
	return st, &st.plusB, &st.plusA
}

// apply advances the feed by one item. A link is reported up only once both
// sides have journaled "+" for each other, and down on the first "-" from
// either side. A tombstone marks a born, alive node dead at its last_seen
// time; a removed tombstone brings it back as born again.
func (b *feedBuilder) apply(it journalItem) {
	if it.entry == nil { // birth metric
		b.nodes[it.node] = stateAlive
		b.emit(it.time, EventBorn, it.node, b.births[it.node].parent, "")
		return
	}
	x, e := it.node, it.entry
	y := e.GetPeerNodeId()
	if y == "" || y == x {
		log.Printf("chronicle: sporeprint: node %s seq %d: %v with peer %q ignored", x, e.GetSeq(), e.GetEvent(), y)
		return
	}
	switch e.GetEvent() {
	case sporepb.LinkEvent_LINK_ADD:
		st, sideX, sideY := b.side(x, y)
		if *sideX {
			return // repeated "+"
		}
		*sideX = true
		if *sideY && !st.link {
			st.link = true
			b.emit(it.time, EventLinkUp, x, y, linkUpDetail(e.GetDetail()))
		}
	case sporepb.LinkEvent_LINK_REMOVE:
		st, sideX, _ := b.side(x, y)
		*sideX = false
		if st.link {
			st.link = false
			b.emit(it.time, EventLinkDown, x, y, e.GetDetail())
		}
	case sporepb.LinkEvent_TOMBSTONE:
		if _, born := b.births[y]; !born || b.nodes[y] != stateAlive {
			return
		}
		b.nodes[y] = stateDead
		b.emit(lastSeen(it), EventDied, y, "", "")
	case sporepb.LinkEvent_TOMBSTONE_REMOVED:
		if b.nodes[y] != stateDead {
			return
		}
		b.nodes[y] = stateAlive
		b.emit(it.time, EventBorn, y, "", "")
	}
}

// linkUpDetail maps the journal reason to the sporeprint one: both birth
// reasons become "birth", the rest pass through.
func linkUpDetail(d string) string {
	switch d {
	case "born_from", "gave_birth": // linkjournal.DetailBornFrom, DetailGaveBirth
		return "birth"
	}
	return d
}

// lastSeen reads the death time from a TOMBSTONE detail "last_seen=<RFC3339>".
// An unreadable detail falls back to the entry's own time.
func lastSeen(it journalItem) time.Time {
	d := it.entry.GetDetail()
	at, err := time.Parse(time.RFC3339Nano, strings.TrimPrefix(d, "last_seen="))
	if err != nil {
		log.Printf("chronicle: sporeprint: node %s seq %d: tombstone detail %q has no last_seen, using entry time", it.node, it.entry.GetSeq(), d)
		return it.time
	}
	return at.UTC()
}

// WriteSporeprintCSV builds the event feed and writes it to outPath as
// time_utc,event,node_id,peer_id,detail. Seq gaps go to gaps.txt
// in the same directory; without gaps no gaps.txt is left there.
func WriteSporeprintCSV(snapshots []*sporepb.MetricsSnapshot, outPath string) error {
	events, gaps := BuildSporeprint(snapshots)
	if err := writeGaps(gaps, filepath.Join(filepath.Dir(outPath), GapsFileName)); err != nil {
		return err
	}
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if err := w.Write([]string{"time_utc", "event", "node_id", "peer_id", "detail"}); err != nil {
		return err
	}
	for _, ev := range events {
		if err := w.Write([]string{ev.Time.UTC().Format(time.RFC3339Nano), ev.Event, ev.NodeID, ev.PeerID, ev.Detail}); err != nil {
			return err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	return f.Close()
}

// writeGaps writes one line per gap, or removes a stale file from an
// earlier export when there are none.
func writeGaps(gaps []SeqGap, path string) error {
	if len(gaps) == 0 {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return nil
	}
	var sb strings.Builder
	for _, g := range gaps {
		if g.From == g.To {
			fmt.Fprintf(&sb, "node %s: missing seq %d\n", g.NodeID, g.From)
		} else {
			fmt.Fprintf(&sb, "node %s: missing seq %d-%d\n", g.NodeID, g.From, g.To)
		}
	}
	return os.WriteFile(path, []byte(sb.String()), 0o644)
}
