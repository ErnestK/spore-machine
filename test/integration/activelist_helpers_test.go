package integration_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"sporemachine/internal/node"
	"sporemachine/internal/passivegraph"
	"sporemachine/internal/rpcclient"
	"sporemachine/internal/sporepb"
)

// deadAddr is an address nobody listens on; used for neighbours that are
// never dialled in a test (ping and search tickers are an hour long).
const deadAddr = "127.0.0.1:1"

// timing is what node.SetTimingForTest takes. quiet keeps every ticker an
// hour long so only Trigger* calls act.
type timing struct{ ping, search, heartbeat, cleanup time.Duration }

var quiet = timing{time.Hour, time.Hour, time.Hour, time.Hour}

// bootNode is spinNode with the timing set before Run, an optional hook run
// before Run, and the node's private key returned. After Run it waits until
// gRPC answers and the start-up search step (woken in activelist.New) is done,
// so leaves added by the test afterwards are not picked up by it.
func bootNode(t *testing.T, genesis *sporepb.Genesis, id string, parent *node.Node, tm timing, beforeRun func(*node.Node)) (*node.Node, ed25519.PrivateKey) {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate node key: %v", err)
	}
	cfg := node.Config{
		Genesis:    genesis,
		Identity:   id,
		PrivateKey: priv,
		Host:       "127.0.0.1",
		DBPath:     filepath.Join(t.TempDir(), id+".db"),
	}
	if parent != nil {
		cfg.ParentID = parent.Identity()
		cfg.ParentLeaf = parent.Graph().OwnLeaf()
	}
	n, err := node.New(cfg, time.Now().UTC().Format(time.RFC3339))
	if err != nil {
		t.Fatalf("node.New(%s): %v", id, err)
	}
	if parent != nil {
		parent.Graph().AddBirthLeaf(id, n.Address(), priv.Public().(ed25519.PublicKey))
		parent.AddChildForTest(id, n.Address())
	}
	n.SetTimingForTest(tm.ping, tm.search, tm.heartbeat, tm.cleanup)
	if beforeRun != nil {
		beforeRun(n)
	}
	go func() { _ = n.Run() }()
	t.Cleanup(n.Shutdown)
	eventually(t, 3*time.Second, func() bool { return alive(n.Address()) }, "node %s should start serving", id)
	time.Sleep(100 * time.Millisecond)
	return n, priv
}

// alive reports whether a node at addr answers Ping.
func alive(addr string) bool {
	client, conn, err := rpcclient.Dial(addr)
	if err != nil {
		return false
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err = client.Ping(ctx, &sporepb.PingRequest{FromNodeId: "probe"})
	return err == nil
}

// link makes two real nodes active neighbours that hold each other's leaf.
func link(a, b *node.Node) {
	a.Graph().Accept(b.Graph().OwnLeaf())
	b.Graph().Accept(a.Graph().OwnLeaf())
	a.AddChildForTest(b.Identity(), b.Address())
	b.AddChildForTest(a.Identity(), a.Address())
}

// addFake puts f's signed leaf (version 1, given links) into n's graph and
// makes f an active neighbour of n.
func addFake(n *node.Node, f *fakeNode, links ...string) {
	n.Graph().Accept(f.leaf(1, links...))
	n.AddChildForTest(f.id, f.addr)
}

// dummyIDs returns k distinct ids used only as link entries in leaves.
func dummyIDs(prefix string, k int) []string {
	out := make([]string, k)
	for i := range out {
		out[i] = prefix + "-" + strconv.Itoa(i)
	}
	return out
}

// --- byte formats of signed messages (copied from internal/activelist) -----

func pingPayload(toID string, isNeighbour bool) []byte {
	return []byte("ping|" + toID + "|" + strconv.FormatBool(isNeighbour))
}

func befriendPayload(r *sporepb.BefriendRequest) []byte {
	return []byte("befriend|" + r.GetFromNodeId() + "|" + r.GetFromAddress() + "|" + r.GetToNodeId() + "|" + strconv.FormatBool(r.GetForce()))
}

func befriendRespPayload(toID string, accepted bool) []byte {
	return []byte("befriend-resp|" + toID + "|" + strconv.FormatBool(accepted))
}

func disconnectPayload(fromID, toID string) []byte {
	return []byte("disconnect|" + fromID + "|" + toID)
}

// --- fake node --------------------------------------------------------------

type pingMode int

const (
	pingOK           pingMode = iota // signed, is_neighbour = true
	pingNotNeighbour                 // signed, is_neighbour = false
	pingSilent                       // RPC error: a miss
)

// befriendLog records Befriend requests from several fakes in arrival order.
type befriendLog struct {
	mu   sync.Mutex
	reqs []*sporepb.BefriendRequest
}

func (l *befriendLog) add(r *sporepb.BefriendRequest) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reqs = append(l.reqs, r)
}

func (l *befriendLog) all() []*sporepb.BefriendRequest {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]*sporepb.BefriendRequest(nil), l.reqs...)
}

// fakeNode is a test-held identity (node_id + Ed25519 key) served by a
// minimal NodeService that records what it receives.
type fakeNode struct {
	sporepb.UnimplementedNodeServiceServer
	id   string
	pub  ed25519.PublicKey
	priv ed25519.PrivateKey
	addr string

	mu           sync.Mutex
	ping         pingMode
	accept       bool
	log          *befriendLog
	befriends    []*sporepb.BefriendRequest
	disconnects  []*sporepb.DisconnectRequest
	gossipReqs   []*sporepb.GossipExchange
	pushes       []*sporepb.PushLeavesRequest
	gossipAnswer *sporepb.GossipExchange
}

func newFakeNode(t *testing.T, id string) *fakeNode {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &fakeNode{id: id, pub: pub, priv: priv, addr: lis.Addr().String(), accept: true}
	srv := grpc.NewServer()
	sporepb.RegisterNodeServiceServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return f
}

// leaf returns f's leaf with the given version and links, signed by f.
func (f *fakeNode) leaf(version int64, links ...string) *sporepb.Leaf {
	l := append([]string(nil), links...)
	sort.Strings(l)
	body := &sporepb.LeafBody{NodeId: f.id, Address: f.addr, PublicKey: f.pub, Version: version, Links: l}
	sig, err := passivegraph.SignBody(f.priv, body)
	if err != nil {
		panic(err)
	}
	return &sporepb.Leaf{Body: body, Signature: sig}
}

// befriendReq is a correctly signed Befriend from f to toID.
func (f *fakeNode) befriendReq(toID string, force bool) *sporepb.BefriendRequest {
	r := &sporepb.BefriendRequest{FromNodeId: f.id, FromAddress: f.addr, ToNodeId: toID, Force: force, SenderLeaf: f.leaf(1)}
	r.Signature = ed25519.Sign(f.priv, befriendPayload(r))
	return r
}

// disconnectReq is a correctly signed Disconnect from f to toID.
func (f *fakeNode) disconnectReq(toID string) *sporepb.DisconnectRequest {
	return &sporepb.DisconnectRequest{FromNodeId: f.id, ToNodeId: toID, Signature: ed25519.Sign(f.priv, disconnectPayload(f.id, toID))}
}

func (f *fakeNode) setPing(m pingMode) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ping = m
}

func (f *fakeNode) setAccept(ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.accept = ok
}

func (f *fakeNode) setGossipAnswer(a *sporepb.GossipExchange) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gossipAnswer = a
}

func (f *fakeNode) Ping(_ context.Context, req *sporepb.PingRequest) (*sporepb.PingResponse, error) {
	f.mu.Lock()
	m := f.ping
	f.mu.Unlock()
	switch m {
	case pingSilent:
		return nil, status.Error(codes.Unavailable, "silent")
	case pingNotNeighbour:
		return &sporepb.PingResponse{IsNeighbour: false, Signature: ed25519.Sign(f.priv, pingPayload(req.GetFromNodeId(), false))}, nil
	default:
		return &sporepb.PingResponse{IsNeighbour: true, Signature: ed25519.Sign(f.priv, pingPayload(req.GetFromNodeId(), true))}, nil
	}
}

func (f *fakeNode) Befriend(_ context.Context, req *sporepb.BefriendRequest) (*sporepb.BefriendResponse, error) {
	f.mu.Lock()
	f.befriends = append(f.befriends, req)
	ok, lg := f.accept, f.log
	f.mu.Unlock()
	if lg != nil {
		lg.add(req)
	}
	return &sporepb.BefriendResponse{Accepted: ok, Signature: ed25519.Sign(f.priv, befriendRespPayload(req.GetFromNodeId(), ok))}, nil
}

func (f *fakeNode) Disconnect(_ context.Context, req *sporepb.DisconnectRequest) (*sporepb.DisconnectAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disconnects = append(f.disconnects, req)
	return &sporepb.DisconnectAck{}, nil
}

func (f *fakeNode) GossipRound(_ context.Context, req *sporepb.GossipExchange) (*sporepb.GossipExchange, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gossipReqs = append(f.gossipReqs, req)
	if f.gossipAnswer != nil {
		return f.gossipAnswer, nil
	}
	return &sporepb.GossipExchange{}, nil
}

func (f *fakeNode) PushLeaves(_ context.Context, req *sporepb.PushLeavesRequest) (*sporepb.PushLeavesAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pushes = append(f.pushes, req)
	return &sporepb.PushLeavesAck{}, nil
}

func (f *fakeNode) befriendCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.befriends)
}

func (f *fakeNode) disconnectsSeen() []*sporepb.DisconnectRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*sporepb.DisconnectRequest(nil), f.disconnects...)
}

// --- RPC shortcuts ----------------------------------------------------------

func callBefriend(t *testing.T, addr string, req *sporepb.BefriendRequest) *sporepb.BefriendResponse {
	t.Helper()
	client, closeConn := dial(t, addr)
	defer closeConn()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := client.Befriend(ctx, req)
	if err != nil {
		t.Fatalf("Befriend: %v", err)
	}
	return resp
}

func callDisconnect(t *testing.T, addr string, req *sporepb.DisconnectRequest) {
	t.Helper()
	client, closeConn := dial(t, addr)
	defer closeConn()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := client.Disconnect(ctx, req); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
}

func callPushLeaves(t *testing.T, addr string, leaves ...*sporepb.Leaf) {
	t.Helper()
	client, closeConn := dial(t, addr)
	defer closeConn()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := client.PushLeaves(ctx, &sporepb.PushLeavesRequest{Leaves: leaves}); err != nil {
		t.Fatalf("PushLeaves: %v", err)
	}
}

// --- journal helpers --------------------------------------------------------

type jEntry struct {
	event  sporepb.LinkEvent
	peer   string
	detail string
}

// journalFrom returns n's pending journal entries from index i on.
func journalFrom(n *node.Node, i int) []jEntry {
	var out []jEntry
	for _, e := range n.Journal().Pending()[i:] {
		out = append(out, jEntry{e.GetEvent(), e.GetPeerNodeId(), e.GetDetail()})
	}
	return out
}

func hasEntry(es []jEntry, want jEntry) bool {
	for _, e := range es {
		if e == want {
			return true
		}
	}
	return false
}

// maxLinksInJournal replays LINK_ADD/LINK_REMOVE and returns the largest
// number of links the node ever had.
func maxLinksInJournal(n *node.Node) int {
	cur, top := 0, 0
	for _, e := range n.Journal().Pending() {
		switch e.GetEvent() {
		case sporepb.LinkEvent_LINK_ADD:
			cur++
		case sporepb.LinkEvent_LINK_REMOVE:
			cur--
		}
		if cur > top {
			top = cur
		}
	}
	return top
}

func neighbourIDs(n *node.Node) []string {
	var ids []string
	for _, p := range n.Neighbours() {
		ids = append(ids, p.ID)
	}
	return ids
}
