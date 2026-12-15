package integration_test

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"sporemachine/internal/node"
	"sporemachine/internal/passivegraph"
	"sporemachine/internal/sporepb"
)

// A whole birth. The child journals its parent with `born_from` and starts with
// its own signed leaf v1, links = [parent]; the parent journals `gave_birth`
// and holds the unsigned v0 birth leaf; after a gossip round the parent holds
// the child's own leaf (v >= 1).
func TestWholeBirth(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	p, _ := bootNode(t, genesis, "p", nil, quiet, nil)
	c, cPriv := bootNode(t, genesis, "c", p, quiet, nil)

	if got := journalFrom(c, 0); !slices.Equal(got, []jEntry{{sporepb.LinkEvent_LINK_ADD, "p", "born_from"}}) {
		t.Fatalf("child journal = %v, want LINK_ADD p born_from", got)
	}
	own := c.Graph().OwnLeaf()
	if b := own.GetBody(); b.GetVersion() != 1 || !slices.Equal(b.GetLinks(), []string{"p"}) || b.GetParentId() != "p" {
		t.Fatalf("child own leaf = %v, want v1, links [p], parent p", b)
	}
	if !passivegraph.VerifyLeaf(cPriv.Public().(ed25519.PublicKey), own) {
		t.Fatalf("child own leaf is not signed by the child's key")
	}
	if !hasEntry(journalFrom(p, 0), jEntry{sporepb.LinkEvent_LINK_ADD, "c", "gave_birth"}) {
		t.Fatalf("parent journal has no LINK_ADD c gave_birth: %v", journalFrom(p, 0))
	}
	birth, ok := p.Graph().Leaf("c")
	if !ok || birth.GetBody().GetVersion() != 0 || len(birth.GetSignature()) != 0 {
		t.Fatalf("parent should hold the unsigned v0 birth leaf, got %v", birth)
	}

	c.TriggerGossipRound()
	eventually(t, 3*time.Second, func() bool {
		l, ok := p.Graph().Leaf("c")
		return ok && l.GetBody().GetVersion() >= 1
	}, "parent should get the child's own leaf after a round")
}

// fakeBiome is a Spawn service that records norn messages and sends offers.
type fakeBiome struct {
	sporepb.UnimplementedSpawnServer
	addr string

	mu     sync.Mutex
	stream sporepb.Spawn_QueueServer
	msgs   []string // "ready", "pause", "confirm:<offer>:<uuid>", "decline:<offer>:<reason>"
	sendMu sync.Mutex
}

func startFakeBiome(t *testing.T) *fakeBiome {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	b := &fakeBiome{addr: lis.Addr().String()}
	srv := grpc.NewServer()
	sporepb.RegisterSpawnServer(srv, b)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return b
}

func (b *fakeBiome) Queue(s sporepb.Spawn_QueueServer) error {
	b.mu.Lock()
	b.stream = s
	b.mu.Unlock()
	for {
		m, err := s.Recv()
		if err != nil {
			return err
		}
		var k string
		switch {
		case m.GetReady() != nil:
			k = "ready"
		case m.GetPause() != nil:
			k = "pause"
		case m.GetConfirm() != nil:
			k = "confirm:" + m.GetConfirm().GetOfferId() + ":" + m.GetConfirm().GetNodeUuid()
		case m.GetDecline() != nil:
			k = "decline:" + m.GetDecline().GetOfferId() + ":" + m.GetDecline().GetReason()
		}
		b.mu.Lock()
		b.msgs = append(b.msgs, k)
		b.mu.Unlock()
	}
}

func (b *fakeBiome) messages() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.msgs...)
}

func (b *fakeBiome) connected() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stream != nil
}

// queued reports whether the norn's latest ready/pause was "ready".
func (b *fakeBiome) queued() bool {
	ms := b.messages()
	return slices.Index(ms, "ready") >= 0 && lastIndex(ms, "ready") > lastIndex(ms, "pause")
}

func lastIndex(ms []string, k string) int {
	for i := len(ms) - 1; i >= 0; i-- {
		if ms[i] == k {
			return i
		}
	}
	return -1
}

// offer sends an Offer. The address has no port on purpose: if the node
// agrees, norn's install stops at parsing it and never reaches Docker.
func (b *fakeBiome) offer(t *testing.T, id string) {
	t.Helper()
	b.mu.Lock()
	s := b.stream
	b.mu.Unlock()
	b.sendMu.Lock()
	defer b.sendMu.Unlock()
	if err := s.Send(&sporepb.BiomeMessage{Body: &sporepb.BiomeMessage_Offer{Offer: &sporepb.Offer{
		OfferId: id, Machine: "m1", Address: "no-port", DecisionTimeoutMs: 3000,
	}}}); err != nil {
		t.Fatalf("send offer: %v", err)
	}
}

// With a full active list (5/5) the node pauses and refuses a spawn offer; once
// a slot is freed it resumes (Ready) and agrees (Confirm). Driven through a
// fake biome over the real norn stream.
func TestFullListPausesSpawnAndFreedSlotResumes(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	biome := startFakeBiome(t)
	genesis.SpawnRules = &sporepb.SpawnRules{BiomeAddress: biome.addr}

	var fakes []*fakeNode
	for _, id := range dummyIDs("f", 5) {
		fakes = append(fakes, newFakeNode(t, id))
	}
	n, _ := bootNode(t, genesis, "n", nil, quiet, func(n *node.Node) {
		for _, f := range fakes {
			addFake(n, f)
		}
	})

	eventually(t, 3*time.Second, biome.connected, "norn should connect to the biome")
	time.Sleep(300 * time.Millisecond)
	if biome.queued() {
		t.Fatalf("a node with 5/5 should not stand in the queue: %v", biome.messages())
	}
	biome.offer(t, "o1")
	eventually(t, 3*time.Second, func() bool { return slices.Contains(biome.messages(), "decline:o1:node declined") },
		"full node should decline the offer, got %v", biome.messages())

	callDisconnect(t, n.Address(), fakes[0].disconnectReq("n")) // slot freed
	// spawncontrol re-checks the slot on a fixed 5 s ticker.
	eventually(t, 8*time.Second, biome.queued, "freed slot should resume the norn, got %v", biome.messages())

	biome.offer(t, "o2")
	var uuid string
	eventually(t, 3*time.Second, func() bool {
		for _, m := range biome.messages() {
			if _, err := fmt.Sscanf(m, "confirm:o2:%s", &uuid); err == nil {
				return true
			}
		}
		return false
	}, "node with a free slot should agree, got %v", biome.messages())
	if l, ok := n.Graph().Leaf(uuid); !ok || l.GetBody().GetVersion() != 0 {
		t.Fatalf("parent should hold the v0 birth leaf of %s", uuid)
	}
}

// Terminate goes along active lists. Chain A–B–C plus D known only in A's
// passive graph: a valid Terminate sent to A stops A, B and C, D keeps running;
// a forged signature changes nothing.
func TestTerminateFollowsActiveLinksOnly(t *testing.T) {
	owner := newTestOwner(t)
	genesis, _, _ := newGenesis(t, owner, "test-net")
	a, _ := bootNode(t, genesis, "a", nil, quiet, nil)
	b, _ := bootNode(t, genesis, "b", a, quiet, nil)
	c, _ := bootNode(t, genesis, "c", b, quiet, nil)
	d, _ := bootNode(t, genesis, "d", nil, quiet, nil)
	a.Graph().Accept(d.Graph().OwnLeaf())
	if a.IsNeighbour("d") {
		t.Fatalf("setup: D must not be A's neighbour")
	}
	all := []*node.Node{a, b, c, d}

	client, closeConn := dial(t, a.Address())
	defer closeConn()
	forger := newTestOwner(t)
	ack, err := client.SubmitTerminate(t.Context(), signedTerminate(t, forger, genesis.GetNetworkId()))
	if err != nil || ack.GetReceived() {
		t.Fatalf("forged Terminate: err=%v received=%v, want received=false", err, ack.GetReceived())
	}
	time.Sleep(300 * time.Millisecond)
	for _, n := range all {
		if !alive(n.Address()) {
			t.Fatalf("%s stopped on a forged Terminate", n.Identity())
		}
	}

	ack, err = client.SubmitTerminate(t.Context(), signedTerminate(t, owner, genesis.GetNetworkId()))
	if err != nil || !ack.GetReceived() {
		t.Fatalf("valid Terminate: err=%v received=%v", err, ack.GetReceived())
	}
	for _, n := range []*node.Node{a, b, c} {
		eventually(t, 5*time.Second, func() bool { return !alive(n.Address()) }, "%s should stop", n.Identity())
	}
	if !alive(d.Address()) {
		t.Fatalf("D is not on any active link and should keep running")
	}
}

// Without node.key the node does not start: node.New returns an error before
// opening storage or a listener.
func TestNodeWithoutKeyDoesNotStart(t *testing.T) {
	genesis, _, _ := newGenesis(t, newTestOwner(t), "test-net")
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()
	db := filepath.Join(t.TempDir(), "n.db")

	n, err := node.New(node.Config{Genesis: genesis, Identity: "n", Host: "127.0.0.1", Port: port, DBPath: db}, "")
	if err == nil {
		n.Shutdown()
		t.Fatalf("node.New without a private key should fail")
	}
	again, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("port %d is held after a failed start: %v", port, err)
	}
	_ = again.Close()
	if _, err := os.Stat(db); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("storage was opened before the key check: %v", err)
	}
}
