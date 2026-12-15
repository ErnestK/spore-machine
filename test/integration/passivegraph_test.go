package integration_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"sporemachine/internal/node"
	"sporemachine/internal/sporepb"
)

// storedVersion is the version of id's leaf in n's graph, -1 if none.
func storedVersion(n *node.Node, id string) int64 {
	l, ok := n.Graph().Leaf(id)
	if !ok {
		return -1
	}
	return l.GetBody().GetVersion()
}

// tombstoneFor pushes f's leaf at version v to n and lets n's cleanup remove
// it, leaving a tombstone at version v. It shortens death to 5×20 ms only for
// the Cleanup call and restores it afterwards.
func tombstoneFor(t *testing.T, n *node.Node, f *fakeNode, v int64) {
	t.Helper()
	callPushLeaves(t, n.Address(), f.leaf(v))
	if storedVersion(n, f.id) != v {
		t.Fatalf("setup: %s v%d not stored", f.id, v)
	}
	n.Graph().SetTimingForTest(20*time.Millisecond, time.Hour)
	time.Sleep(150 * time.Millisecond)
	n.Graph().Cleanup()
	n.Graph().SetTimingForTest(time.Hour, time.Hour)
	if !n.Graph().HasTombstone(f.id) {
		t.Fatalf("setup: no tombstone for %s", f.id)
	}
}

// With v5 stored, incoming v4 and another v5 are dropped and v6 is accepted
// (each through PushLeaves, the gossip intake).
func TestLeafVersionOnlyNewerAccepted(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	n, _ := bootNode(t, genesis, "n", nil, quiet, nil)
	f := newFakeNode(t, "f")

	callPushLeaves(t, n.Address(), f.leaf(5, "a"))
	if v := storedVersion(n, "f"); v != 5 {
		t.Fatalf("v5 should be stored, got %d", v)
	}
	callPushLeaves(t, n.Address(), f.leaf(4, "b"))
	callPushLeaves(t, n.Address(), f.leaf(5, "c")) // same version, other body
	l, _ := n.Graph().Leaf("f")
	if l.GetBody().GetVersion() != 5 || !slices.Equal(l.GetBody().GetLinks(), []string{"a"}) {
		t.Fatalf("v4 / second v5 replaced the stored leaf: %v", l.GetBody())
	}
	callPushLeaves(t, n.Address(), f.leaf(6, "d"))
	if v := storedVersion(n, "f"); v != 6 {
		t.Fatalf("v6 should be accepted, stored %d", v)
	}
}

// A tombstone at v5 drops leaves with version ≤ 5; v6 lifts it and journals
// TOMBSTONE_REMOVED.
func TestTombstoneBlocksOldVersionsAndLiftsOnNewer(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	n, _ := bootNode(t, genesis, "n", nil, quiet, nil)
	f := newFakeNode(t, "f")
	tombstoneFor(t, n, f, 5)
	mark := len(n.Journal().Pending())

	callPushLeaves(t, n.Address(), f.leaf(4))
	callPushLeaves(t, n.Address(), f.leaf(5))
	if storedVersion(n, "f") != -1 || !n.Graph().HasTombstone("f") {
		t.Fatalf("versions <= tombstone should be dropped")
	}
	callPushLeaves(t, n.Address(), f.leaf(6))
	if storedVersion(n, "f") != 6 || n.Graph().HasTombstone("f") {
		t.Fatalf("v6 should be stored and lift the tombstone")
	}
	if got := journalFrom(n, mark); !slices.Equal(got, []jEntry{{sporepb.LinkEvent_TOMBSTONE_REMOVED, "f", ""}}) {
		t.Fatalf("journal = %v, want one TOMBSTONE_REMOVED f", got)
	}
}

// A killed neighbour's leaf stops growing; after 5 (shortened) heartbeats
// cleanup removes it, sets a tombstone and journals TOMBSTONE with
// `last_seen=<time>`. The active list is not touched: only ping removes
// neighbours.
func TestKilledNodeLeafRemovedAfterFiveHeartbeats(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	short := timing{ping: time.Hour, search: time.Hour, heartbeat: 100 * time.Millisecond, cleanup: 50 * time.Millisecond}
	a, _ := bootNode(t, genesis, "a", nil, short, nil)
	b, _ := bootNode(t, genesis, "b", nil, quiet, nil)
	link(a, b)
	b.Shutdown()

	eventually(t, 3*time.Second, func() bool { return a.Graph().HasTombstone("b") }, "B's leaf should die")
	if _, ok := a.Graph().Leaf("b"); ok {
		t.Fatalf("B's leaf should be removed")
	}
	var ts *jEntry
	for _, e := range journalFrom(a, 0) {
		if e.event == sporepb.LinkEvent_TOMBSTONE && e.peer == "b" {
			e := e
			ts = &e
		}
		if e.event == sporepb.LinkEvent_LINK_REMOVE {
			t.Fatalf("cleanup must not touch the active list: %v", e)
		}
	}
	if ts == nil {
		t.Fatalf("no TOMBSTONE b in journal")
	}
	if _, err := time.Parse(time.RFC3339, strings.TrimPrefix(ts.detail, "last_seen=")); err != nil || !strings.HasPrefix(ts.detail, "last_seen=") {
		t.Fatalf("detail = %q, want last_seen=<RFC3339>", ts.detail)
	}
	if !a.IsNeighbour("b") {
		t.Fatalf("B should stay in A's active list until ping removes it")
	}
}

// The version-map exchange. As responder, the node returns leaves the caller
// lacks or has older and asks for ids it lacks or has older, but not those it
// holds a tombstone for at the same or a higher version. As initiator, it
// stores the newer leaves from the answer and PushLeaves exactly the requested
// leaves it has.
func TestVersionMapSync(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	n, _ := bootNode(t, genesis, "n", nil, quiet, nil)
	tomb := newFakeNode(t, "t")
	tombstoneFor(t, n, tomb, 5)
	y := newFakeNode(t, "y")
	callPushLeaves(t, n.Address(), y.leaf(2))

	t.Run("responder", func(t *testing.T) {
		client, closeConn := dial(t, n.Address())
		defer closeConn()
		resp, err := client.GossipRound(t.Context(), &sporepb.GossipExchange{
			GraphVersions: map[string]int64{"t": 5, "u": 1, "y": 1},
		})
		if err != nil {
			t.Fatalf("GossipRound: %v", err)
		}
		if got := resp.GetGraphWanted(); !slices.Equal(got, []string{"u"}) {
			t.Fatalf("graph_wanted = %v, want [u] (t is tombstoned at v5)", got)
		}
		got := map[string]int64{}
		for _, l := range resp.GetGraphLeaves() {
			got[l.GetBody().GetNodeId()] = l.GetBody().GetVersion()
		}
		if got["y"] != 2 || got["n"] == 0 || len(got) != 2 {
			t.Fatalf("graph_leaves = %v, want y v2 and n's own leaf", got)
		}

		resp, err = client.GossipRound(t.Context(), &sporepb.GossipExchange{GraphVersions: map[string]int64{"t": 6}})
		if err != nil {
			t.Fatalf("GossipRound: %v", err)
		}
		if got := resp.GetGraphWanted(); !slices.Equal(got, []string{"t"}) {
			t.Fatalf("graph_wanted = %v, want [t] for a version above the tombstone", got)
		}
	})

	t.Run("initiator", func(t *testing.T) {
		f := newFakeNode(t, "f")
		addFake(n, f)
		x := newFakeNode(t, "x")
		f.setGossipAnswer(&sporepb.GossipExchange{
			GraphLeaves: []*sporepb.Leaf{x.leaf(3)},
			GraphWanted: []string{"y", "n", "nobody"},
		})
		n.TriggerGossipRound()

		if v := storedVersion(n, "x"); v != 3 {
			t.Fatalf("x v3 from the answer should be stored, got %d", v)
		}
		f.mu.Lock()
		reqs, pushes := f.gossipReqs, f.pushes
		f.mu.Unlock()
		if len(reqs) != 1 {
			t.Fatalf("fake got %d GossipRound calls, want 1", len(reqs))
		}
		if _, ok := reqs[0].GetGraphVersions()["t"]; ok {
			t.Fatalf("version map should not list a tombstoned id: %v", reqs[0].GetGraphVersions())
		}
		if len(pushes) != 1 {
			t.Fatalf("fake got %d PushLeaves, want 1", len(pushes))
		}
		var ids []string
		for _, l := range pushes[0].GetLeaves() {
			ids = append(ids, l.GetBody().GetNodeId())
		}
		slices.Sort(ids)
		if !slices.Equal(ids, []string{"n", "y"}) {
			t.Fatalf("PushLeaves carried %v, want exactly the asked leaves it has: [n y]", ids)
		}
	})
}
