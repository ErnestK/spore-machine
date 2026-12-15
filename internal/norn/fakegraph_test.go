package norn

import (
	"crypto/ed25519"
	"sync"

	"sporemachine/internal/sporepb"
)

// fakeGraph records birth leaves and hands out a fixed own leaf.
type fakeGraph struct {
	mu     sync.Mutex
	births map[string]ed25519.PublicKey
	own    *sporepb.Leaf
}

func newFakeGraph() *fakeGraph {
	return &fakeGraph{
		births: map[string]ed25519.PublicKey{},
		own:    &sporepb.Leaf{Body: &sporepb.LeafBody{NodeId: "parent-id", Address: "parent:7000", Version: 5}, Signature: []byte("sig")},
	}
}

func (g *fakeGraph) AddBirthLeaf(childID, _ string, pub ed25519.PublicKey) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.births[childID] = pub
	return true
}

func (g *fakeGraph) OwnLeaf() *sporepb.Leaf { return g.own }

func (g *fakeGraph) birthCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.births)
}
