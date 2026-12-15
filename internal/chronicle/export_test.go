package chronicle

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sporemachine/internal/sporepb"
)

// at returns 2026-11-18T11:<min>:00Z as RFC 3339.
func at(min int) string { return fmt.Sprintf("2026-11-18T11:%02d:00Z", min) }

func snap(node, created, parent string, journal ...*sporepb.LinkJournalEntry) *sporepb.MetricsSnapshot {
	return &sporepb.MetricsSnapshot{NodeId: node, CreatedAtUtc: created, ParentId: parent, LinkJournal: journal}
}

func entry(seq int64, min int, ev sporepb.LinkEvent, peer, detail string) *sporepb.LinkJournalEntry {
	return &sporepb.LinkJournalEntry{Seq: seq, TimeUtc: at(min), Event: ev, PeerNodeId: peer, Detail: detail}
}

const (
	add     = sporepb.LinkEvent_LINK_ADD
	remove  = sporepb.LinkEvent_LINK_REMOVE
	tomb    = sporepb.LinkEvent_TOMBSTONE
	untomb  = sporepb.LinkEvent_TOMBSTONE_REMOVED
	header  = "time_utc,event,node_id,peer_id,detail"
	rootA   = "a"
	childB  = "b"
	otherC  = "c"
	missing = "ghost"
)

// row formats one expected sporeprint line.
func row(min int, event, node, peer, detail string) string {
	return strings.Join([]string{at(min), event, node, peer, detail}, ",")
}

func eventRows(events []SporeprintEvent) []string {
	var out []string
	for _, e := range events {
		out = append(out, strings.Join([]string{e.Time.UTC().Format("2006-01-02T15:04:05Z07:00"), e.Event, e.NodeID, e.PeerID, e.Detail}, ","))
	}
	return out
}

func TestBuildSporeprint(t *testing.T) {
	tests := []struct {
		name     string
		snaps    []*sporepb.MetricsSnapshot
		want     []string
		wantGaps []SeqGap
	}{
		{
			name: "birth then link_up once both sides are plus",
			snaps: []*sporepb.MetricsSnapshot{
				snap(rootA, at(0), "", entry(1, 2, add, childB, "gave_birth")),
				snap(childB, at(1), rootA, entry(1, 1, add, rootA, "born_from")),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, rootA, ""),
				// The parent's record is the second "+", so it gives the event.
				row(2, "link_up", rootA, childB, "birth"),
			},
		},
		{
			name: "repeated plus is ignored",
			snaps: []*sporepb.MetricsSnapshot{
				snap(rootA, at(0), "",
					entry(1, 2, add, childB, "friend_accepted"),
					entry(2, 3, add, childB, "force"),  // repeated, link not up yet
					entry(3, 6, add, childB, "force")), // repeated, link already up
				snap(childB, at(1), "",
					entry(1, 4, add, rootA, "friend_accepted"),
					entry(2, 5, add, rootA, "force")),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, "", ""),
				row(4, "link_up", childB, rootA, "friend_accepted"),
			},
		},
		{
			name: "link_down only when the link existed",
			snaps: []*sporepb.MetricsSnapshot{
				snap(rootA, at(0), "",
					entry(1, 2, remove, childB, "ping_timeout"), // no link yet
					entry(2, 3, add, childB, "force"),
					entry(3, 6, remove, childB, "ping_timeout")), // already down
				snap(childB, at(1), "",
					entry(1, 4, add, rootA, "force"),
					entry(2, 5, remove, rootA, "evicted")),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, "", ""),
				row(4, "link_up", childB, rootA, "force"),
				row(5, "link_down", childB, rootA, "evicted"),
			},
		},
		{
			name: "died via tombstone at last_seen, sorted by that time",
			snaps: []*sporepb.MetricsSnapshot{
				snap(rootA, at(0), "",
					entry(1, 10, add, otherC, "friend_accepted"),
					entry(2, 20, tomb, childB, "last_seen="+at(5)),
					entry(3, 21, tomb, childB, "last_seen="+at(6))), // already dead
				snap(childB, at(1), rootA),
				snap(otherC, at(2), "",
					entry(1, 9, add, rootA, "friend_accepted"),
					entry(2, 22, tomb, childB, "last_seen="+at(7))), // already dead
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, rootA, ""),
				row(2, "born", otherC, "", ""),
				row(5, "died", childB, "", ""),
				row(10, "link_up", rootA, otherC, "friend_accepted"),
			},
		},
		{
			name: "tombstones about a node without birth metric are ignored",
			snaps: []*sporepb.MetricsSnapshot{
				snap(rootA, at(0), "",
					entry(1, 5, tomb, missing, "last_seen="+at(3)),
					entry(2, 6, untomb, missing, "")),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
			},
		},
		{
			name: "resurrection via TOMBSTONE_REMOVED and a second death",
			snaps: []*sporepb.MetricsSnapshot{
				snap(rootA, at(0), "",
					entry(1, 10, untomb, childB, ""), // B alive: nothing
					entry(2, 20, tomb, childB, "last_seen="+at(5)),
					entry(3, 25, untomb, childB, ""),
					entry(4, 26, untomb, childB, ""), // already alive again
					entry(5, 40, tomb, childB, "last_seen="+at(35))),
				snap(childB, at(1), rootA),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, rootA, ""),
				row(5, "died", childB, "", ""),
				row(25, "born", childB, "", ""),
				row(35, "died", childB, "", ""),
			},
		},
		{
			name: "clock skew: one side's minus before the other's plus gives no link",
			snaps: []*sporepb.MetricsSnapshot{
				// A's clock runs ahead: its "+" lands after B's "+" and "−".
				snap(rootA, at(0), "", entry(1, 10, add, childB, "friend_accepted")),
				snap(childB, at(1), "",
					entry(1, 5, add, rootA, "friend_accepted"),
					entry(2, 6, remove, rootA, "ping_timeout")),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, "", ""),
			},
		},
		{
			name: "clock jumping back within a node keeps seq order",
			snaps: []*sporepb.MetricsSnapshot{
				// A's seq 2 has an earlier time than seq 1; it must still be
				// applied after seq 1, so the link goes up and then down.
				snap(rootA, at(0), "",
					entry(1, 10, add, childB, "force"),
					entry(2, 4, remove, childB, "not_neighbour")),
				snap(childB, at(1), "", entry(1, 5, add, rootA, "force")),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, "", ""),
				row(4, "link_down", rootA, childB, "not_neighbour"),
				row(10, "link_up", rootA, childB, "force"),
			},
		},
		{
			name: "seq dedupe across snapshots of one node",
			snaps: []*sporepb.MetricsSnapshot{
				snap(rootA, at(0), "", entry(1, 3, add, childB, "force")),
				snap(rootA, at(0), "",
					entry(1, 3, add, childB, "force"),
					entry(2, 7, remove, childB, "evicted")),
				snap(childB, at(1), "", entry(1, 2, add, rootA, "force")),
				snap(childB, at(1), "", entry(1, 2, add, rootA, "force")),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, "", ""),
				row(3, "link_up", rootA, childB, "force"),
				row(7, "link_down", rootA, childB, "evicted"),
			},
		},
		{
			name: "seq gaps are reported and the build goes on",
			snaps: []*sporepb.MetricsSnapshot{
				snap(rootA, at(0), "",
					entry(1, 2, add, childB, "force"),
					entry(4, 5, remove, childB, "ping_timeout")),
				snap(rootA, at(0), "", entry(5, 6, add, childB, "force"), entry(7, 8, add, otherC, "force")),
				snap(childB, at(1), "", entry(3, 3, add, rootA, "force")),
			},
			want: []string{
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, "", ""),
				row(3, "link_up", childB, rootA, "force"),
				row(5, "link_down", rootA, childB, "ping_timeout"),
				row(6, "link_up", rootA, childB, "force"),
			},
			wantGaps: []SeqGap{
				{NodeID: rootA, From: 2, To: 3},
				{NodeID: rootA, From: 6, To: 6},
				{NodeID: childB, From: 1, To: 2},
			},
		},
		{
			name: "empty input",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			events, gaps := BuildSporeprint(tc.snaps)
			if got := eventRows(events); !slices.Equal(got, tc.want) {
				t.Errorf("events:\n got  %q\n want %q", got, tc.want)
			}
			if !slices.Equal(gaps, tc.wantGaps) {
				t.Errorf("gaps = %v, want %v", gaps, tc.wantGaps)
			}
		})
	}
}

func readCSV(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range records {
		out = append(out, strings.Join(r, ","))
	}
	return out
}

func TestWriteSporeprintCSV(t *testing.T) {
	linked := []*sporepb.MetricsSnapshot{
		snap(rootA, at(0), "", entry(1, 2, add, childB, "gave_birth")),
		snap(childB, at(1), rootA, entry(1, 1, add, rootA, "born_from")),
	}
	withGap := []*sporepb.MetricsSnapshot{
		snap(rootA, at(0), "", entry(1, 2, add, childB, "force"), entry(3, 4, add, otherC, "force")),
		snap(childB, at(1), "", entry(2, 3, add, rootA, "force")),
	}
	tests := []struct {
		name       string
		snaps      []*sporepb.MetricsSnapshot
		staleGaps  bool // a gaps.txt from an earlier export is already there
		wantRows   []string
		wantGapTxt string // "" means no gaps.txt
	}{
		{
			name:     "header only for no snapshots",
			wantRows: []string{header},
		},
		{
			name:  "event feed without gaps leaves no gaps.txt",
			snaps: linked,
			wantRows: []string{
				header,
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, rootA, ""),
				row(2, "link_up", rootA, childB, "birth"),
			},
		},
		{
			name:      "stale gaps.txt is removed when there are no gaps",
			snaps:     linked,
			staleGaps: true,
			wantRows: []string{
				header,
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, rootA, ""),
				row(2, "link_up", rootA, childB, "birth"),
			},
		},
		{
			name:  "gaps go to gaps.txt next to sporeprint.csv",
			snaps: withGap,
			wantRows: []string{
				header,
				row(0, "born", rootA, "", ""),
				row(1, "born", childB, "", ""),
				row(3, "link_up", childB, rootA, "force"),
			},
			wantGapTxt: "node a: missing seq 2\nnode b: missing seq 1\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			out := filepath.Join(dir, "sporeprint.csv")
			gapsPath := filepath.Join(dir, GapsFileName)
			if tc.staleGaps {
				if err := os.WriteFile(gapsPath, []byte("old\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := WriteSporeprintCSV(tc.snaps, out); err != nil {
				t.Fatalf("WriteSporeprintCSV: %v", err)
			}
			if got := readCSV(t, out); !slices.Equal(got, tc.wantRows) {
				t.Errorf("sporeprint.csv:\n got  %q\n want %q", got, tc.wantRows)
			}
			data, err := os.ReadFile(gapsPath)
			switch {
			case tc.wantGapTxt == "":
				if !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("gaps.txt exists (err=%v, content %q), want none", err, data)
				}
			case err != nil:
				t.Errorf("read gaps.txt: %v", err)
			case string(data) != tc.wantGapTxt:
				t.Errorf("gaps.txt = %q, want %q", data, tc.wantGapTxt)
			}
		})
	}
}

func TestWriteMetricsCSV_OneRowPerSnapshotOldestFirst(t *testing.T) {
	snapshots := []*sporepb.MetricsSnapshot{
		{NodeId: "node-b", TimestampUnix: 1795002282, CpuPercent: 0.234, MemoryRssBytes: 86507520, Goroutines: 18,
			MerkleSync: &sporepb.MerkleSyncStats{Rounds: 1, ObjectsSynced: 3, BytesSynced: 454}},
		{NodeId: "node-a", TimestampUnix: 1795002252},
		{NodeId: "node-a", TimestampUnix: 1795002282},
	}
	out := filepath.Join(t.TempDir(), "metrics.csv")
	if err := WriteMetricsCSV(snapshots, out); err != nil {
		t.Fatalf("WriteMetricsCSV: %v", err)
	}
	want := []string{
		"snapshot_at_utc,node_id,cpu_percent,memory_rss_mb,goroutines,merkle_rounds,merkle_objects_synced,merkle_bytes_synced",
		"2026-11-18T11:44:12Z,node-a,0.00,0.0,0,0,0,0",
		"2026-11-18T11:44:42Z,node-a,0.00,0.0,0,0,0,0",
		"2026-11-18T11:44:42Z,node-b,0.23,82.5,18,1,3,454",
	}
	if got := readCSV(t, out); !slices.Equal(got, want) {
		t.Errorf("metrics.csv:\n got  %q\n want %q", got, want)
	}
}
