package integration_test

import (
	"testing"
	"time"
)

// A child born from A starts with A as its only active neighbour and A lists
// the child. A third node D, also A's child, learns the new child's leaf only
// through the graph version map in a gossip round with A (GossipExchange
// carries no peer list).
func TestChildLeafSpreadsViaVersionMap(t *testing.T) {
	owner := newTestOwner(t)
	genesis, _, _ := newGenesis(t, owner, "test-net")

	a := spinNode(t, genesis, "a", nil)
	d := spinNode(t, genesis, "d", a)
	c := spinNode(t, genesis, "c", a)

	if !a.IsNeighbour(c.Identity()) || !c.IsNeighbour(a.Identity()) {
		t.Fatalf("A and C should be active neighbours after the birth")
	}
	if _, ok := d.Graph().Leaf(c.Identity()); ok {
		t.Fatalf("D should not have C's leaf before any gossip round")
	}

	// C's own signed leaf (version >= 1) reaches A first, then D pulls it.
	c.TriggerGossipRound()
	eventually(t, 3*time.Second, func() bool {
		l, ok := a.Graph().Leaf(c.Identity())
		return ok && l.GetBody().GetVersion() >= 1
	}, "A should get C's signed leaf from a round started by C")

	d.TriggerGossipRound()
	eventually(t, 3*time.Second, func() bool {
		_, ok := d.Graph().Leaf(c.Identity())
		return ok
	}, "D should learn C's leaf via A's version map")
}
