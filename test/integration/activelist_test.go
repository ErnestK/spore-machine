package integration_test

import (
	"crypto/ed25519"
	"slices"
	"sync"
	"testing"
	"time"

	"sporemachine/internal/sporepb"
)

// A stranger's Befriend takes the last free slot between the parent's "agree"
// and SpawnCompleted. AddChild then evicts the neighbour with the most links by
// its leaf (not the child), journals `evicted` before `gave_birth`, the list
// never exceeds 5, and the evicted node drops the parent with `evicted`.
func TestAddChildEvictsMostLinkedWhenStrangerTookLastSlot(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	p, _ := bootNode(t, genesis, "p", nil, quiet, nil)
	e, _ := bootNode(t, genesis, "e", nil, quiet, nil)

	// E: a real neighbour of P whose leaf shows 4 links (P + 3 others).
	link(p, e)
	for _, id := range dummyIDs("e-x", 3) {
		e.AddChildForTest(id, deadAddr)
	}
	p.Graph().Accept(e.Graph().OwnLeaf())

	// Three more neighbours of P with 1 link each: P has 4/5.
	for _, id := range []string{"f1", "f2", "f3"} {
		addFake(p, newFakeNode(t, id), "p")
	}
	if got := len(p.Neighbours()); got != 4 {
		t.Fatalf("setup: P has %d neighbours, want 4", got)
	}

	// The stranger takes the 5th slot.
	s := newFakeNode(t, "s")
	if resp := callBefriend(t, p.Address(), s.befriendReq("p", false)); !resp.GetAccepted() {
		t.Fatalf("stranger's Befriend into a free slot should be accepted")
	}
	mark := len(p.Journal().Pending())

	c, _ := bootNode(t, genesis, "c", p, quiet, nil) // AddChild as on SpawnCompleted

	want := []jEntry{
		{sporepb.LinkEvent_LINK_REMOVE, "e", "evicted"},
		{sporepb.LinkEvent_LINK_ADD, "c", "gave_birth"},
	}
	if got := journalFrom(p, mark); !slices.Equal(got, want) {
		t.Fatalf("P journal after AddChild = %v, want %v", got, want)
	}
	if got, want := neighbourIDs(p), []string{"c", "f1", "f2", "f3", "s"}; !slices.Equal(got, want) {
		t.Fatalf("P neighbours = %v, want %v", got, want)
	}
	if top := maxLinksInJournal(p); top > 5 {
		t.Fatalf("P had %d links at some point, want at most 5", top)
	}
	if !c.IsNeighbour("p") {
		t.Fatalf("child should keep the parent as neighbour")
	}
	eventually(t, 3*time.Second, func() bool {
		return !e.IsNeighbour("p") && hasEntry(journalFrom(e, 0), jEntry{sporepb.LinkEvent_LINK_REMOVE, "p", "evicted"})
	}, "evicted E should drop P with `evicted`")
}

// Two nodes that send each other Befriend at the same time end with one
// symmetric link: each lists the other once, the journal has one LINK_ADD on
// each side, and each own leaf links the other.
func TestCrossingBefriendsGiveOneLink(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	a, _ := bootNode(t, genesis, "a", nil, quiet, nil)
	b, _ := bootNode(t, genesis, "b", nil, quiet, nil)
	a.Graph().Accept(b.Graph().OwnLeaf())
	b.Graph().Accept(a.Graph().OwnLeaf())

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); a.TriggerSearch() }()
	go func() { defer wg.Done(); b.TriggerSearch() }()
	wg.Wait()

	check := func(name string, ids []string, journal []jEntry, links []string, other string) {
		t.Helper()
		if !slices.Equal(ids, []string{other}) {
			t.Errorf("%s neighbours = %v, want [%s]", name, ids, other)
		}
		adds := 0
		for _, e := range journal {
			if e.event == sporepb.LinkEvent_LINK_ADD && e.peer == other {
				adds++
			}
		}
		if adds != 1 {
			t.Errorf("%s journal has %d LINK_ADD for %s, want 1: %v", name, adds, other, journal)
		}
		if !slices.Equal(links, []string{other}) {
			t.Errorf("%s own leaf links = %v, want [%s]", name, links, other)
		}
	}
	check("A", neighbourIDs(a), journalFrom(a, 0), a.Graph().OwnLeaf().GetBody().GetLinks(), "b")
	check("B", neighbourIDs(b), journalFrom(b, 0), b.Graph().OwnLeaf().GetBody().GetLinks(), "a")
}

// A full list takes a non-force Befriend only by evicting a neighbour whose
// leaf shows a full list (5 links); that neighbour gets Disconnect and drops
// the link with `evicted`. Without such a neighbour the request is refused and
// nothing changes.
func TestFullListBefriendEvictsOnlyNeighbourWithFullList(t *testing.T) {
	t.Run("full neighbour present", func(t *testing.T) {
		genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
		p, _ := bootNode(t, genesis, "p", nil, quiet, nil)
		e, _ := bootNode(t, genesis, "e", nil, quiet, nil)
		link(p, e)
		for _, id := range dummyIDs("e-x", 4) {
			e.AddChildForTest(id, deadAddr) // E: 5/5
		}
		p.Graph().Accept(e.Graph().OwnLeaf())
		for _, id := range []string{"f1", "f2", "f3", "f4"} {
			addFake(p, newFakeNode(t, id), "p", "z")
		}
		mark := len(p.Journal().Pending())

		s := newFakeNode(t, "s")
		if resp := callBefriend(t, p.Address(), s.befriendReq("p", false)); !resp.GetAccepted() {
			t.Fatalf("Befriend should be accepted by evicting E")
		}
		want := []jEntry{
			{sporepb.LinkEvent_LINK_REMOVE, "e", "evicted"},
			{sporepb.LinkEvent_LINK_ADD, "s", "friend_accepted"},
		}
		if got := journalFrom(p, mark); !slices.Equal(got, want) {
			t.Fatalf("P journal = %v, want %v", got, want)
		}
		eventually(t, 3*time.Second, func() bool {
			return !e.IsNeighbour("p") && hasEntry(journalFrom(e, 0), jEntry{sporepb.LinkEvent_LINK_REMOVE, "p", "evicted"})
		}, "E should get Disconnect and drop P with `evicted`")
	})

	t.Run("no full neighbour", func(t *testing.T) {
		genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
		p, _ := bootNode(t, genesis, "p", nil, quiet, nil)
		var fakes []*fakeNode
		for i, id := range []string{"f1", "f2", "f3", "f4", "f5"} {
			f := newFakeNode(t, id)
			addFake(p, f, dummyIDs(id, i)...) // 0..4 links, none full
			fakes = append(fakes, f)
		}
		before := neighbourIDs(p)
		mark := len(p.Journal().Pending())

		s := newFakeNode(t, "s")
		if resp := callBefriend(t, p.Address(), s.befriendReq("p", false)); resp.GetAccepted() {
			t.Fatalf("Befriend into a full list without a full neighbour should be refused")
		}
		time.Sleep(200 * time.Millisecond)
		if got := neighbourIDs(p); !slices.Equal(got, before) {
			t.Fatalf("neighbours changed: %v -> %v", before, got)
		}
		if got := journalFrom(p, mark); len(got) != 0 {
			t.Fatalf("journal changed on refusal: %v", got)
		}
		for _, f := range fakes {
			if d := f.disconnectsSeen(); len(d) != 0 {
				t.Fatalf("%s got Disconnect on a refused Befriend", f.id)
			}
		}
	})
}

// Force into a full list is always accepted; the neighbour with the most links
// by leaf is evicted (Disconnect) and the newcomer is journalled with `force`.
func TestForceIntoFullListEvictsMostLinked(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	p, pPriv := bootNode(t, genesis, "p", nil, quiet, nil)
	counts := map[string]int{"f1": 1, "f2": 1, "f3": 2, "f4": 4, "f5": 1}
	fakes := map[string]*fakeNode{}
	for _, id := range []string{"f1", "f2", "f3", "f4", "f5"} {
		f := newFakeNode(t, id)
		addFake(p, f, dummyIDs(id, counts[id])...)
		fakes[id] = f
	}
	mark := len(p.Journal().Pending())

	s := newFakeNode(t, "s")
	if resp := callBefriend(t, p.Address(), s.befriendReq("p", true)); !resp.GetAccepted() {
		t.Fatalf("force should always be accepted")
	}
	want := []jEntry{
		{sporepb.LinkEvent_LINK_REMOVE, "f4", "evicted"},
		{sporepb.LinkEvent_LINK_ADD, "s", "force"},
	}
	if got := journalFrom(p, mark); !slices.Equal(got, want) {
		t.Fatalf("P journal = %v, want %v", got, want)
	}
	if got := len(p.Neighbours()); got != 5 {
		t.Fatalf("P has %d neighbours, want 5", got)
	}
	pPub := pPriv.Public().(ed25519.PublicKey)
	eventually(t, 3*time.Second, func() bool {
		d := fakes["f4"].disconnectsSeen()
		return len(d) == 1 && d[0].GetToNodeId() == "f4" &&
			ed25519.Verify(pPub, disconnectPayload("p", "f4"), d[0].GetSignature())
	}, "f4 should receive a signed Disconnect from P")
}

// Force is sent only once at least ceil(60% × all leaves) have been asked.
// Graph: self + 9 refusing fakes = 10 leaves, so the mark is 6 asked. Steps 1–6
// send plain Befriend to distinct candidates; step 7 sends force. Three unasked
// candidates are still left at step 7, so the separate rule "force when no
// unasked candidate is left" is not what triggers it.
func TestForceOnlyAfterSixtyPercentAsked(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	n, _ := bootNode(t, genesis, "n", nil, quiet, nil)
	lg := &befriendLog{}
	for _, id := range dummyIDs("f", 9) {
		f := newFakeNode(t, id)
		f.log = lg
		f.setAccept(false)
		n.Graph().Accept(f.leaf(1))
	}
	if got := n.Graph().LeafCount(); got != 10 {
		t.Fatalf("LeafCount = %d, want 10", got)
	}

	for i := 0; i < 7; i++ {
		n.TriggerSearch()
	}
	reqs := lg.all()
	if len(reqs) != 7 {
		t.Fatalf("got %d Befriend requests, want 7", len(reqs))
	}
	seen := map[string]bool{}
	for i, r := range reqs[:6] {
		if r.GetForce() {
			t.Fatalf("request %d is force before 6 of 10 leaves were asked", i+1)
		}
		if seen[r.GetToNodeId()] {
			t.Fatalf("candidate %s asked twice in one search", r.GetToNodeId())
		}
		seen[r.GetToNodeId()] = true
	}
	if !reqs[6].GetForce() {
		t.Fatalf("request 7 should be force once 6 of 10 leaves were asked")
	}
	if len(n.Neighbours()) != 0 {
		t.Fatalf("refusing fakes should not become neighbours")
	}
}

// With only itself and its neighbours in the graph the search sends nothing;
// once a gossip round brings another leaf the next step sends Befriend to it.
func TestTinyGraphWaitsForGossip(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	p, _ := bootNode(t, genesis, "p", nil, quiet, nil)
	f := newFakeNode(t, "f")
	p.Graph().Accept(f.leaf(1))
	c, _ := bootNode(t, genesis, "c", p, quiet, nil)

	c.TriggerSearch()
	if n := f.befriendCount(); n != 0 {
		t.Fatalf("tiny graph: %d Befriend sent, want 0", n)
	}

	c.TriggerGossipRound()
	eventually(t, 3*time.Second, func() bool { _, ok := c.Graph().Leaf("f"); return ok },
		"gossip round with P should bring F's leaf")

	c.TriggerSearch()
	if n := f.befriendCount(); n != 1 {
		t.Fatalf("after gossip: %d Befriend sent, want 1", n)
	}
	if !c.IsNeighbour("f") {
		t.Fatalf("accepted Befriend should add F as neighbour")
	}
	if !hasEntry(journalFrom(c, 0), jEntry{sporepb.LinkEvent_LINK_ADD, "f", "friend_accepted"}) {
		t.Fatalf("journal should have LINK_ADD f friend_accepted")
	}
}

// Three missed pings in a row remove a neighbour with `ping_timeout`; a valid
// answer between misses resets the counter.
func TestThreeMissedPingsRemoveNeighbour(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	n, _ := bootNode(t, genesis, "n", nil, quiet, nil)
	f := newFakeNode(t, "f")
	addFake(n, f)

	step := func(m pingMode, wantNeighbour bool, label string) {
		t.Helper()
		f.setPing(m)
		n.TriggerPing()
		if n.IsNeighbour("f") != wantNeighbour {
			t.Fatalf("%s: IsNeighbour(f) = %v, want %v", label, !wantNeighbour, wantNeighbour)
		}
	}
	step(pingSilent, true, "miss 1")
	step(pingSilent, true, "miss 2")
	step(pingOK, true, "valid answer")
	step(pingSilent, true, "miss 1 after reset")
	step(pingSilent, true, "miss 2 after reset")
	step(pingSilent, false, "miss 3 after reset")

	es := journalFrom(n, 0)
	if last := es[len(es)-1]; last != (jEntry{sporepb.LinkEvent_LINK_REMOVE, "f", "ping_timeout"}) {
		t.Fatalf("last journal entry = %v, want LINK_REMOVE f ping_timeout", last)
	}
}

// An incoming Ping only answers is_neighbour (signed) and changes nothing; a
// signed "not neighbour" answer to our ping removes the ghost link in one round
// with `not_neighbour`.
func TestGhostLinkRemovedByNotNeighbourAnswer(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	n, nPriv := bootNode(t, genesis, "n", nil, quiet, nil)
	f := newFakeNode(t, "f")
	addFake(n, f)
	nPub := nPriv.Public().(ed25519.PublicKey)

	before, mark := neighbourIDs(n), len(n.Journal().Pending())
	client, closeConn := dial(t, n.Address())
	defer closeConn()
	for _, tc := range []struct {
		from string
		want bool
	}{{"stranger", false}, {"f", true}} {
		resp, err := client.Ping(t.Context(), &sporepb.PingRequest{FromNodeId: tc.from})
		if err != nil {
			t.Fatalf("Ping: %v", err)
		}
		if resp.GetIsNeighbour() != tc.want || !ed25519.Verify(nPub, pingPayload(tc.from, tc.want), resp.GetSignature()) {
			t.Fatalf("Ping from %s: is_neighbour=%v (want %v) or bad signature", tc.from, resp.GetIsNeighbour(), tc.want)
		}
	}
	if got := neighbourIDs(n); !slices.Equal(got, before) || len(journalFrom(n, mark)) != 0 {
		t.Fatalf("incoming Ping changed state: neighbours %v -> %v, journal %v", before, got, journalFrom(n, mark))
	}

	f.setPing(pingNotNeighbour)
	n.TriggerPing()
	if n.IsNeighbour("f") {
		t.Fatalf("a signed not-neighbour answer should remove F in one round")
	}
	if got := journalFrom(n, mark); !slices.Equal(got, []jEntry{{sporepb.LinkEvent_LINK_REMOVE, "f", "not_neighbour"}}) {
		t.Fatalf("journal = %v, want one LINK_REMOVE f not_neighbour", got)
	}
}

// A signed Disconnect from a neighbour removes it with `evicted`; one from a
// non-neighbour (known leaf, valid signature) is ignored.
func TestDisconnectFromNeighbourOnly(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	n, _ := bootNode(t, genesis, "n", nil, quiet, nil)
	f := newFakeNode(t, "f")
	addFake(n, f)
	g := newFakeNode(t, "g")
	n.Graph().Accept(g.leaf(1))
	mark := len(n.Journal().Pending())

	callDisconnect(t, n.Address(), g.disconnectReq("n"))
	if got := journalFrom(n, mark); len(got) != 0 || !n.IsNeighbour("f") {
		t.Fatalf("Disconnect from a non-neighbour should be ignored, journal %v", got)
	}

	callDisconnect(t, n.Address(), f.disconnectReq("n"))
	if n.IsNeighbour("f") {
		t.Fatalf("Disconnect from neighbour F should remove it")
	}
	if got := journalFrom(n, mark); !slices.Equal(got, []jEntry{{sporepb.LinkEvent_LINK_REMOVE, "f", "evicted"}}) {
		t.Fatalf("journal = %v, want one LINK_REMOVE f evicted", got)
	}
}
