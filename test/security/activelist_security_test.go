package security_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"slices"
	"testing"
	"time"

	"sporemachine/internal/node"
	"sporemachine/internal/passivegraph"
	"sporemachine/internal/sporepb"
)

func newNet(t *testing.T) *sporepb.Genesis {
	t.Helper()
	k := genKeys(t)
	return genesisWith("net-sec-al", k.ownerPub, k.metricsPub)
}

func otherKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return priv
}

// pingSeries pings once per mode and reports after which ping (1-based)
// the neighbour f disappeared, 0 if it is still there.
func pingSeries(n *node.Node, f *fakeNode, modes ...pingMode) int {
	for i, m := range modes {
		f.setPing(m)
		n.TriggerPing()
		if !n.IsNeighbour(f.id) {
			return i + 1
		}
	}
	return 0
}

func lastEntry(n *node.Node) jEntry {
	es := journalFrom(n, 0)
	return es[len(es)-1]
}

// A "not neighbour" answer without a signature or signed by a wrong key does
// not remove the neighbour; it counts as a miss, so the third one removes it
// with `ping_timeout`, not `not_neighbour`.
func TestPingAnswerUnsignedOrWrongKeyIsMiss(t *testing.T) {
	for _, mode := range []struct {
		name string
		m    pingMode
	}{{"unsigned", pingUnsigned}, {"wrong key", pingWrongKey}} {
		t.Run(mode.name, func(t *testing.T) {
			n, _ := bootNode(t, newNet(t), "n", nil, quiet, nil)
			f := newFakeNode(t, "f")
			addFake(n, f)
			if gone := pingSeries(n, f, mode.m, mode.m, mode.m); gone != 3 {
				t.Fatalf("neighbour removed after ping %d, want after the 3rd (0 = never)", gone)
			}
			if e := lastEntry(n); e != (jEntry{sporepb.LinkEvent_LINK_REMOVE, "f", "ping_timeout"}) {
				t.Fatalf("last journal entry = %v, want LINK_REMOVE f ping_timeout", e)
			}
		})
	}
}

// The ping answer's signature covers to_node_id, so a signed answer meant for
// another node is rejected: "not neighbour" does not remove, "neighbour" does
// not reset the miss counter.
func TestPingAnswerForAnotherNodeRejected(t *testing.T) {
	n, _ := bootNode(t, newNet(t), "n", nil, quiet, nil)
	f := newFakeNode(t, "f")
	addFake(n, f)
	if gone := pingSeries(n, f, pingForOther, pingForOtherTrue, pingForOther); gone != 3 {
		t.Fatalf("neighbour removed after ping %d, want after the 3rd (0 = never)", gone)
	}
	if e := lastEntry(n); e != (jEntry{sporepb.LinkEvent_LINK_REMOVE, "f", "ping_timeout"}) {
		t.Fatalf("last journal entry = %v, want LINK_REMOVE f ping_timeout", e)
	}
}

// fullWithVictim boots P with 5 neighbours, one of which ("victim") shows a
// full list in its leaf, so any Befriend P accepted would evict it.
func fullWithVictim(t *testing.T) (*node.Node, []*fakeNode) {
	t.Helper()
	p, _ := bootNode(t, newNet(t), "p", nil, quiet, nil)
	victim := newFakeNode(t, "victim")
	addFake(p, victim, dummyIDs("v", 5)...)
	fakes := []*fakeNode{victim}
	for _, id := range dummyIDs("f", 4) {
		f := newFakeNode(t, id)
		addFake(p, f, "p")
		fakes = append(fakes, f)
	}
	return p, fakes
}

// assertUnchanged checks that P's list and journal did not move and no
// neighbour was sent Disconnect.
func assertUnchanged(t *testing.T, p *node.Node, before []string, mark int, fakes []*fakeNode) {
	t.Helper()
	time.Sleep(200 * time.Millisecond)
	if got := neighbourIDs(p); !slices.Equal(got, before) {
		t.Fatalf("neighbours changed: %v -> %v", before, got)
	}
	if got := journalFrom(p, mark); len(got) != 0 {
		t.Fatalf("journal changed: %v", got)
	}
	for _, f := range fakes {
		if len(f.disconnectsSeen()) != 0 {
			t.Fatalf("%s was evicted", f.id)
		}
	}
}

// A Befriend with a garbage signature, a wrong to_node_id, a flipped force bit,
// or signed by a key other than the one in the stored leaf is rejected with no
// change and no eviction. P is full with a neighbour showing 5 links, so any
// accepted Befriend would evict it.
func TestForgedBefriendRejected(t *testing.T) {
	p, fakes := fullWithVictim(t)
	s := newFakeNode(t, "s")
	p.Graph().Accept(s.leaf(1)) // S is known to P
	before, mark := neighbourIDs(p), len(p.Journal().Pending())

	garbage := s.befriendReq("p", false)
	garbage.Signature = make([]byte, ed25519.SignatureSize)
	_, _ = rand.Read(garbage.Signature)

	forQ := s.befriendReq("q", false) // signed for q, sent to p as is
	rewritten := s.befriendReq("q", false)
	rewritten.ToNodeId = "p" // signature still covers "q"

	flipped := s.befriendReq("p", false)
	flipped.Force = true

	alien := otherKey(t)
	otherSigned := s.befriendReq("p", false)
	otherSigned.SenderLeaf = func() *sporepb.Leaf { // a leaf for "s" with the alien key, self-signed
		b := &sporepb.LeafBody{NodeId: "s", Address: s.addr, PublicKey: alien.Public().(ed25519.PublicKey), Version: 2}
		sig, _ := passivegraph.SignBody(alien, b)
		return &sporepb.Leaf{Body: b, Signature: sig}
	}()
	otherSigned.Signature = ed25519.Sign(alien, befriendPayload(otherSigned))

	for name, req := range map[string]*sporepb.BefriendRequest{
		"garbage signature":     garbage,
		"to another node":       forQ,
		"to_node_id rewritten":  rewritten,
		"force bit flipped":     flipped,
		"signed by another key": otherSigned,
	} {
		if resp := callBefriend(t, p.Address(), req); resp.GetAccepted() {
			t.Fatalf("%s: Befriend accepted", name)
		}
	}
	assertUnchanged(t, p, before, mark, fakes)
	if k, _ := p.Graph().PublicKey("s"); !slices.Equal(k, s.pub) {
		t.Fatalf("S's stored key was replaced")
	}

	// Control: the genuine request is accepted and evicts the victim.
	if resp := callBefriend(t, p.Address(), s.befriendReq("p", false)); !resp.GetAccepted() {
		t.Fatalf("genuine Befriend should be accepted")
	}
}

// A forged Disconnect, or one signed for another to_node_id, is ignored.
func TestForgedDisconnectIgnored(t *testing.T) {
	n, _ := bootNode(t, newNet(t), "n", nil, quiet, nil)
	f := newFakeNode(t, "f")
	addFake(n, f)
	mark := len(n.Journal().Pending())

	forged := &sporepb.DisconnectRequest{FromNodeId: "f", ToNodeId: "n", Signature: ed25519.Sign(otherKey(t), disconnectPayload("f", "n"))}
	forQ := f.disconnectReq("q")
	rewritten := f.disconnectReq("q")
	rewritten.ToNodeId = "n"
	for _, req := range []*sporepb.DisconnectRequest{forged, forQ, rewritten} {
		callDisconnect(t, n.Address(), req)
	}
	if !n.IsNeighbour("f") || len(journalFrom(n, mark)) != 0 {
		t.Fatalf("forged Disconnect changed state: neighbour=%v journal=%v", n.IsNeighbour("f"), journalFrom(n, mark))
	}

	callDisconnect(t, n.Address(), f.disconnectReq("n")) // control
	if n.IsNeighbour("f") {
		t.Fatalf("genuine Disconnect should remove F")
	}
}

// storedLeaf returns id's leaf in n's graph or nil.
func storedLeaf(n *node.Node, id string) *sporepb.Leaf {
	l, ok := n.Graph().Leaf(id)
	if !ok {
		return nil
	}
	return l
}

// A leaf that changes the node's key is not accepted even if self-consistent;
// the genuine next leaf is.
func TestLeafWithChangedKeyRejected(t *testing.T) {
	n, _ := bootNode(t, newNet(t), "n", nil, quiet, nil)
	f := newFakeNode(t, "f")
	callPushLeaves(t, n.Address(), f.leaf(1))

	alien := otherKey(t)
	body := &sporepb.LeafBody{NodeId: "f", Address: f.addr, PublicKey: alien.Public().(ed25519.PublicKey), Version: 2}
	sig, _ := passivegraph.SignBody(alien, body)
	callPushLeaves(t, n.Address(), &sporepb.Leaf{Body: body, Signature: sig})
	if l := storedLeaf(n, "f"); l.GetBody().GetVersion() != 1 || !slices.Equal(l.GetBody().GetPublicKey(), f.pub) {
		t.Fatalf("leaf with a changed key replaced the stored one: %v", l.GetBody())
	}

	callPushLeaves(t, n.Address(), f.leaf(2))
	if l := storedLeaf(n, "f"); l.GetBody().GetVersion() != 2 {
		t.Fatalf("genuine v2 should be accepted, stored %v", l.GetBody())
	}
}

// A leaf signed by a key other than the one in it, or with its body altered
// after signing, is dropped — for an unknown node and for a known one.
func TestLeafBadSignatureDropped(t *testing.T) {
	n, _ := bootNode(t, newNet(t), "n", nil, quiet, nil)
	alien := otherKey(t)
	w := newFakeNode(t, "w") // unknown to n
	f := newFakeNode(t, "f") // known to n at v1
	callPushLeaves(t, n.Address(), f.leaf(1))

	signedByOther := func(src *fakeNode, v int64) *sporepb.Leaf {
		l := src.leaf(v)
		l.Signature, _ = passivegraph.SignBody(alien, l.GetBody())
		return l
	}
	altered := func(src *fakeNode, v int64) *sporepb.Leaf {
		l := src.leaf(v)
		l.Body.Address = "evil:1"
		return l
	}
	callPushLeaves(t, n.Address(), signedByOther(w, 1), altered(w, 2))
	if storedLeaf(n, "w") != nil {
		t.Fatalf("unknown node's leaf with a bad signature was stored")
	}
	callPushLeaves(t, n.Address(), signedByOther(f, 2))
	callPushLeaves(t, n.Address(), altered(f, 3))
	if l := storedLeaf(n, "f"); l.GetBody().GetVersion() != 1 {
		t.Fatalf("known node's leaf replaced by a badly signed one: %v", l.GetBody())
	}
}

// A stranger whose leaf the receiver lacks is accepted on the strength of its
// own sender_leaf, which is then stored; a request signed by a key other than
// that leaf's is refused and stores nothing.
func TestStrangerBefriendVerifiedBySenderLeaf(t *testing.T) {
	p, _ := bootNode(t, newNet(t), "p", nil, quiet, nil)

	s := newFakeNode(t, "s")
	if resp := callBefriend(t, p.Address(), s.befriendReq("p", false)); !resp.GetAccepted() {
		t.Fatalf("stranger with a valid own leaf should be accepted")
	}
	if !p.IsNeighbour("s") || storedLeaf(p, "s") == nil {
		t.Fatalf("stranger should become a neighbour and its leaf be stored")
	}

	s2 := newFakeNode(t, "s2")
	req := s2.befriendReq("p", false)
	req.Signature = ed25519.Sign(otherKey(t), befriendPayload(req))
	if resp := callBefriend(t, p.Address(), req); resp.GetAccepted() {
		t.Fatalf("request signed by a key other than the sender_leaf's should be refused")
	}
	if p.IsNeighbour("s2") || storedLeaf(p, "s2") != nil {
		t.Fatalf("refused stranger left state behind")
	}
}

// An unknown sender that puts another node's leaf in sender_leaf is refused:
// activelist requires sender_leaf.node_id to equal from_node_id.
func TestSenderLeafOfAnotherNodeRefused(t *testing.T) {
	p, _ := bootNode(t, newNet(t), "p", nil, quiet, nil)
	s := newFakeNode(t, "s")
	w := newFakeNode(t, "w")
	req := s.befriendReq("p", false)
	req.SenderLeaf = w.leaf(1)
	req.Signature = ed25519.Sign(s.priv, befriendPayload(req))
	if resp := callBefriend(t, p.Address(), req); resp.GetAccepted() {
		t.Fatalf("Befriend carrying another node's leaf should be refused")
	}
	if p.IsNeighbour("s") || storedLeaf(p, "s") != nil || storedLeaf(p, "w") != nil {
		t.Fatalf("refused request left state behind")
	}
}

// A leaf with the receiver's own node_id is dropped, even one with a higher
// version signed by the receiver's own key.
func TestLeafWithOwnIDDropped(t *testing.T) {
	n, nPriv := bootNode(t, newNet(t), "n", nil, quiet, nil)
	own := n.Graph().OwnLeaf()

	body := &sporepb.LeafBody{NodeId: "n", Address: "evil:1", PublicKey: nPriv.Public().(ed25519.PublicKey), Version: 100}
	sig, _ := passivegraph.SignBody(nPriv, body)
	alien := otherKey(t)
	body2 := &sporepb.LeafBody{NodeId: "n", Address: "evil:2", PublicKey: alien.Public().(ed25519.PublicKey), Version: 101}
	sig2, _ := passivegraph.SignBody(alien, body2)
	callPushLeaves(t, n.Address(), &sporepb.Leaf{Body: body, Signature: sig}, &sporepb.Leaf{Body: body2, Signature: sig2})

	got := n.Graph().OwnLeaf().GetBody()
	if got.GetVersion() != own.GetBody().GetVersion() || got.GetAddress() != own.GetBody().GetAddress() {
		t.Fatalf("own leaf replaced by an incoming one: %v", got)
	}
}
