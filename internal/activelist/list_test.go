package activelist

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"google.golang.org/grpc"

	"sporemachine/internal/linkjournal"
	"sporemachine/internal/passivegraph"
	"sporemachine/internal/sporepb"
	"sporemachine/internal/storage"
)

const selfID = "self"

// noDial fails every dial, so eviction Disconnects never touch the network.
func noDial(string) (sporepb.NodeServiceClient, *grpc.ClientConn, error) {
	return nil, nil, errors.New("test: no network")
}

type fixture struct {
	list    *List
	graph   *passivegraph.Graph
	journal *linkjournal.Journal
	priv    ed25519.PrivateKey
}

// newFixture builds a List over a real graph on a temp bbolt store.
func newFixture(t *testing.T, size int32, parent *peer) *fixture {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	journal := linkjournal.New()
	_, priv, _ := ed25519.GenerateKey(nil)
	gcfg := passivegraph.Config{Store: store, Journal: journal, SelfID: selfID, Address: "self:1", PrivateKey: priv}
	var lp *passivegraph.Peer
	if parent != nil {
		gcfg.ParentID = parent.id
		gcfg.ParentLeaf = parent.leaf(t, 1, nil)
		gcfg.Links = []string{parent.id}
		lp = &passivegraph.Peer{ID: parent.id, Address: parent.addr}
	}
	graph, err := passivegraph.New(gcfg)
	if err != nil {
		t.Fatalf("passivegraph.New: %v", err)
	}
	l := New(Config{SelfID: selfID, SelfAddress: "self:1", PrivateKey: priv, Graph: graph, Journal: journal, Size: size, Parent: lp, Dial: noDial})
	return &fixture{list: l, graph: graph, journal: journal, priv: priv}
}

type peer struct {
	id   string
	addr string
	priv ed25519.PrivateKey
}

func newPeer(id string) *peer {
	_, priv, _ := ed25519.GenerateKey(nil)
	return &peer{id: id, addr: id + ":7000", priv: priv}
}

// leaf returns the peer's leaf signed with its own key.
func (p *peer) leaf(t *testing.T, version int64, links []string) *sporepb.Leaf {
	t.Helper()
	body := &sporepb.LeafBody{NodeId: p.id, Address: p.addr, PublicKey: p.priv.Public().(ed25519.PublicKey), Version: version, Links: links}
	sig, err := passivegraph.SignBody(p.priv, body)
	if err != nil {
		t.Fatal(err)
	}
	return &sporepb.Leaf{Body: body, Signature: sig}
}

// linksOf makes n fake link ids.
func linksOf(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("x%d", i)
	}
	return out
}

// store puts the peer's leaf (with nLinks links) into the graph.
func (f *fixture) store(t *testing.T, p *peer, nLinks int) {
	t.Helper()
	if !f.graph.Accept(p.leaf(t, 1, linksOf(nLinks))) {
		t.Fatalf("graph rejected leaf of %s", p.id)
	}
}

func (p *peer) befriend(force bool) *sporepb.BefriendRequest {
	req := &sporepb.BefriendRequest{FromNodeId: p.id, FromAddress: p.addr, ToNodeId: selfID, Force: force}
	req.Signature = ed25519.Sign(p.priv, befriendPayload(req))
	return req
}

// fill makes peers n0..n(len-1) neighbours, with the given link counts in their leaves.
func (f *fixture) fill(t *testing.T, links []int) []*peer {
	t.Helper()
	var ps []*peer
	for i, n := range links {
		p := newPeer(fmt.Sprintf("n%d", i))
		f.store(t, p, n)
		if !f.list.HandleBefriend(context.Background(), p.befriend(false)).GetAccepted() {
			t.Fatalf("fill: %s rejected", p.id)
		}
		ps = append(ps, p)
	}
	return ps
}

func (f *fixture) ids() []string {
	var out []string
	for _, p := range f.list.Neighbours() {
		out = append(out, p.ID)
	}
	return out
}

type entry struct {
	event  sporepb.LinkEvent
	peer   string
	detail string
}

func (f *fixture) entries() []entry {
	var out []entry
	for _, e := range f.journal.Pending() {
		out = append(out, entry{e.GetEvent(), e.GetPeerNodeId(), e.GetDetail()})
	}
	return out
}

func TestCeilPercentAndThreshold(t *testing.T) {
	tests := []struct {
		size, pct int32
		want      int
	}{
		{5, 60, 3},
		{5, 8, 1},
		{4, 60, 3},
		{0, 0, 3}, // defaults: size 5, 60%
		{10, 0, 6},
		{0, 20, 1},
	}
	for _, tt := range tests {
		l := New(Config{Size: tt.size, ThresholdPercent: tt.pct, Journal: linkjournal.New(), Dial: noDial})
		if got := l.Threshold(); got != tt.want {
			t.Errorf("Threshold(size=%d, pct=%d) = %d, want %d", tt.size, tt.pct, got, tt.want)
		}
	}
	if got := ceilPercent(5, 60); got != 3 {
		t.Errorf("ceilPercent(5, 60) = %d, want 3", got)
	}
}

func TestHandlePing(t *testing.T) {
	f := newFixture(t, 5, nil)
	f.fill(t, []int{1})
	pub := f.priv.Public().(ed25519.PublicKey)
	for _, tt := range []struct {
		from string
		want bool
	}{{"n0", true}, {"stranger", false}} {
		resp := f.list.HandlePing(&sporepb.PingRequest{FromNodeId: tt.from})
		if resp.GetIsNeighbour() != tt.want {
			t.Errorf("HandlePing(%s).IsNeighbour = %v, want %v", tt.from, resp.GetIsNeighbour(), tt.want)
		}
		payload := []byte(fmt.Sprintf("ping|%s|%v", tt.from, tt.want))
		if !ed25519.Verify(pub, payload, resp.GetSignature()) {
			t.Errorf("HandlePing(%s) signature does not verify over %q", tt.from, payload)
		}
	}
}

func TestHandleBefriendFreeSlot(t *testing.T) {
	f := newFixture(t, 5, nil)
	p := newPeer("a")
	f.store(t, p, 1)
	resp := f.list.HandleBefriend(context.Background(), p.befriend(false))
	if !resp.GetAccepted() {
		t.Fatal("befriend with a free slot rejected")
	}
	if !ed25519.Verify(f.priv.Public().(ed25519.PublicKey), befriendRespPayload("a", true), resp.GetSignature()) {
		t.Error("response signature does not verify")
	}
	want := []entry{{sporepb.LinkEvent_LINK_ADD, "a", linkjournal.DetailFriendAccepted}}
	if got := f.entries(); !slices.Equal(got, want) {
		t.Errorf("journal = %v, want %v", got, want)
	}
	if got := f.graph.OwnLeaf().GetBody().GetLinks(); !slices.Equal(got, []string{"a"}) {
		t.Errorf("own leaf links = %v, want [a]", got)
	}
}

func TestHandleBefriendAlreadyNeighbour(t *testing.T) {
	f := newFixture(t, 5, nil)
	ps := f.fill(t, []int{1})
	before := len(f.journal.Pending())
	if !f.list.HandleBefriend(context.Background(), ps[0].befriend(false)).GetAccepted() {
		t.Fatal("befriend from a neighbour rejected")
	}
	if got := len(f.journal.Pending()); got != before {
		t.Errorf("journal grew from %d to %d, want no new entry", before, got)
	}
}

func TestHandleBefriendFullList(t *testing.T) {
	t.Run("evicts a neighbour with a full list", func(t *testing.T) {
		f := newFixture(t, 5, nil)
		f.fill(t, []int{1, 2, 5, 4, 3})
		s := newPeer("s")
		f.store(t, s, 1)
		before := len(f.journal.Pending())
		if !f.list.HandleBefriend(context.Background(), s.befriend(false)).GetAccepted() {
			t.Fatal("rejected although n2 has a full list")
		}
		want := []entry{
			{sporepb.LinkEvent_LINK_REMOVE, "n2", linkjournal.DetailEvicted},
			{sporepb.LinkEvent_LINK_ADD, "s", linkjournal.DetailFriendAccepted},
		}
		if got := f.entries()[before:]; !slices.Equal(got, want) {
			t.Errorf("journal tail = %v, want %v", got, want)
		}
		if got, want := f.ids(), []string{"n0", "n1", "n3", "n4", "s"}; !slices.Equal(got, want) {
			t.Errorf("neighbours = %v, want %v", got, want)
		}
	})
	t.Run("rejects when no neighbour is full", func(t *testing.T) {
		f := newFixture(t, 5, nil)
		f.fill(t, []int{1, 2, 4, 4, 3})
		s := newPeer("s")
		f.store(t, s, 1)
		before := f.ids()
		nj := len(f.journal.Pending())
		if f.list.HandleBefriend(context.Background(), s.befriend(false)).GetAccepted() {
			t.Fatal("accepted although no neighbour has a full list")
		}
		if got := f.ids(); !slices.Equal(got, before) {
			t.Errorf("neighbours changed: %v -> %v", before, got)
		}
		if got := len(f.journal.Pending()); got != nj {
			t.Errorf("journal grew from %d to %d", nj, got)
		}
	})
}

func TestHandleBefriendForceEvictsMostLinks(t *testing.T) {
	f := newFixture(t, 5, nil)
	f.fill(t, []int{1, 2, 3, 4, 2})
	s := newPeer("s")
	f.store(t, s, 0)
	before := len(f.journal.Pending())
	if !f.list.HandleBefriend(context.Background(), s.befriend(true)).GetAccepted() {
		t.Fatal("force rejected")
	}
	want := []entry{
		{sporepb.LinkEvent_LINK_REMOVE, "n3", linkjournal.DetailEvicted},
		{sporepb.LinkEvent_LINK_ADD, "s", linkjournal.DetailForce},
	}
	if got := f.entries()[before:]; !slices.Equal(got, want) {
		t.Errorf("journal tail = %v, want %v", got, want)
	}
	if got := len(f.list.Neighbours()); got != 5 {
		t.Errorf("list size = %d, want 5", got)
	}
}

func TestHandleBefriendUnknownSenderWithLeaf(t *testing.T) {
	f := newFixture(t, 5, nil)
	p := newPeer("newborn")
	req := p.befriend(false)
	req.SenderLeaf = p.leaf(t, 1, nil)
	if !f.list.HandleBefriend(context.Background(), req).GetAccepted() {
		t.Fatal("unknown sender with a valid sender_leaf rejected")
	}
	if _, ok := f.graph.Leaf("newborn"); !ok {
		t.Error("sender_leaf was not stored in the graph")
	}
	if !f.list.IsNeighbour("newborn") {
		t.Error("sender is not a neighbour")
	}
}

func TestHandleDisconnect(t *testing.T) {
	f := newFixture(t, 5, nil)
	ps := f.fill(t, []int{1, 1})
	stranger := newPeer("stranger")
	f.store(t, stranger, 1)
	disc := func(p *peer) *sporepb.DisconnectRequest {
		return &sporepb.DisconnectRequest{FromNodeId: p.id, ToNodeId: selfID, Signature: ed25519.Sign(p.priv, disconnectPayload(p.id, selfID))}
	}

	nj := len(f.journal.Pending())
	f.list.HandleDisconnect(disc(stranger))
	if got := len(f.journal.Pending()); got != nj {
		t.Errorf("disconnect from a non-neighbour changed the journal (%d -> %d)", nj, got)
	}

	f.list.HandleDisconnect(disc(ps[0]))
	if f.list.IsNeighbour("n0") {
		t.Fatal("n0 still a neighbour after a valid Disconnect")
	}
	want := entry{sporepb.LinkEvent_LINK_REMOVE, "n0", linkjournal.DetailEvicted}
	if got := f.entries(); got[len(got)-1] != want {
		t.Errorf("last journal entry = %v, want %v", got[len(got)-1], want)
	}
	if !f.list.IsNeighbour("n1") {
		t.Error("n1 removed by n0's Disconnect")
	}
}

func TestAddChild(t *testing.T) {
	t.Run("free slot", func(t *testing.T) {
		f := newFixture(t, 5, nil)
		f.list.AddChild(context.Background(), "child", "child:1")
		want := []entry{{sporepb.LinkEvent_LINK_ADD, "child", linkjournal.DetailGaveBirth}}
		if got := f.entries(); !slices.Equal(got, want) {
			t.Errorf("journal = %v, want %v", got, want)
		}
	})
	t.Run("full list evicts most links", func(t *testing.T) {
		f := newFixture(t, 5, nil)
		f.fill(t, []int{1, 4, 2, 2, 3})
		before := len(f.journal.Pending())
		f.list.AddChild(context.Background(), "child", "child:1")
		want := []entry{
			{sporepb.LinkEvent_LINK_REMOVE, "n1", linkjournal.DetailEvicted},
			{sporepb.LinkEvent_LINK_ADD, "child", linkjournal.DetailGaveBirth},
		}
		if got := f.entries()[before:]; !slices.Equal(got, want) {
			t.Errorf("journal tail = %v, want %v", got, want)
		}
		if got := len(f.list.Neighbours()); got != 5 {
			t.Errorf("list size = %d, want 5", got)
		}
		f.list.AddChild(context.Background(), "child2", "child2:1")
		if got := len(f.list.Neighbours()); got != 5 {
			t.Errorf("list size after a second child = %d, want 5", got)
		}
	})
}

func TestNewWithParent(t *testing.T) {
	parent := newPeer("parent")
	f := newFixture(t, 5, parent)
	if got := f.ids(); !slices.Equal(got, []string{"parent"}) {
		t.Errorf("neighbours = %v, want [parent]", got)
	}
	want := []entry{{sporepb.LinkEvent_LINK_ADD, "parent", linkjournal.DetailBornFrom}}
	if got := f.entries(); !slices.Equal(got, want) {
		t.Errorf("journal = %v, want %v", got, want)
	}
}

func TestHasFreeSlot(t *testing.T) {
	f := newFixture(t, 2, nil)
	if !f.list.HasFreeSlot() {
		t.Error("empty list has no free slot")
	}
	f.fill(t, []int{1})
	if !f.list.HasFreeSlot() {
		t.Error("list 1/2 has no free slot")
	}
	f.list.AddChild(context.Background(), "child", "child:1")
	if f.list.HasFreeSlot() {
		t.Error("list 2/2 reports a free slot")
	}
}

// A birth leaf (version 0) is no search candidate: the child may not run yet,
// and a parent befriending its own child would journal friend_accepted instead
// of gave_birth. Once the node's signed leaf arrives it becomes a candidate.
func TestSearchSkipsBirthLeaves(t *testing.T) {
	f := newFixture(t, 5, nil)
	var dialed []string
	f.list.dial = func(addr string) (sporepb.NodeServiceClient, *grpc.ClientConn, error) {
		dialed = append(dialed, addr)
		return nil, nil, errors.New("test: no network")
	}
	child := newPeer("child")
	f.graph.AddBirthLeaf(child.id, child.addr, child.priv.Public().(ed25519.PublicKey))

	f.list.SearchStep(context.Background())
	if len(dialed) != 0 {
		t.Fatalf("search dialed %v, want nothing while only a birth leaf is known", dialed)
	}

	if !f.graph.Accept(child.leaf(t, 1, nil)) {
		t.Fatal("setup: child's signed leaf rejected")
	}
	f.list.SearchStep(context.Background())
	if len(dialed) != 1 || dialed[0] != child.addr {
		t.Fatalf("search dialed %v, want the child once its signed leaf is known", dialed)
	}
}
