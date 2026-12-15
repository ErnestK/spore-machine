package integration_test

import (
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/cryptoutil"
	"sporemachine/internal/sporepb"
)

// Every metrics snapshot carries only the journal entries since the previous
// one (delta), seq runs on without gaps or repeats across snapshots, an empty
// journal still gives a snapshot, and exported entries leave the node's memory.
func TestJournalInSnapshotsIsDelta(t *testing.T) {
	genesis, metricsPub, metricsPriv := newGenesis(t, newTestOwner(t), "test-net")
	n, _ := bootNode(t, genesis, "n", nil, quiet, nil)

	n.AddChildForTest("x1", deadAddr)
	n.AddChildForTest("x2", deadAddr)
	n.TriggerMetricsCycle()
	if p := n.Journal().Pending(); len(p) != 0 {
		t.Fatalf("exported entries still pending: %v", p)
	}
	n.AddChildForTest("x3", deadAddr)
	n.TriggerMetricsCycle()
	n.TriggerMetricsCycle() // nothing new in the journal

	ids := n.TestAllMetricsObjectIDs()
	if len(ids) != 3 {
		t.Fatalf("got %d snapshots, want 3 (an empty journal still gives one)", len(ids))
	}
	client, closeConn := dial(t, n.Address())
	defer closeConn()
	resp, err := client.GetObjects(t.Context(), &sporepb.GetObjectsRequest{Tree: sporepb.TreeKind_METRICS, ObjectIds: ids})
	if err != nil || len(resp.GetObjects()) != 3 {
		t.Fatalf("GetObjects: err=%v objects=%d", err, len(resp.GetObjects()))
	}

	var sizes []int
	var seqs []int64
	for _, obj := range resp.GetObjects() {
		plain, err := cryptoutil.DecryptMetrics(metricsPub, metricsPriv, obj.GetContent())
		if err != nil {
			t.Fatalf("decrypt: %v", err)
		}
		var snap sporepb.MetricsSnapshot
		if err := proto.Unmarshal(plain, &snap); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		sizes = append(sizes, len(snap.GetLinkJournal()))
		for _, e := range snap.GetLinkJournal() {
			seqs = append(seqs, e.GetSeq())
		}
	}
	slices.Sort(sizes)
	if !slices.Equal(sizes, []int{0, 1, 2}) {
		t.Fatalf("journal sizes per snapshot = %v, want {0, 1, 2}", sizes)
	}
	slices.Sort(seqs)
	if !slices.Equal(seqs, []int64{1, 2, 3}) {
		t.Fatalf("seqs across snapshots = %v, want 1, 2, 3 once each", seqs)
	}

	// Numbering continues after the export, it does not restart.
	n.AddChildForTest("x4", deadAddr)
	eventually(t, time.Second, func() bool { return len(n.Journal().Pending()) == 1 }, "one new entry")
	if s := n.Journal().Pending()[0].GetSeq(); s != 4 {
		t.Fatalf("next seq = %d, want 4", s)
	}
}

// If saving the snapshot fails, the entries stay and go into the next snapshot.
func TestJournalKeptWhenSnapshotSaveFails(t *testing.T) {
	t.Skip("storage failure cannot be injected into a running node without changing production code " +
		"(the store is unexported and Shutdown also stops the node); covered by internal/metrics TestCycle_KeepsJournalWhenSaveFails")
}
