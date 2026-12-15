// Package node wires all node parts together into one process and serves
// NodeService, delegating each call to the relevant part.
package node

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"

	"sporemachine/internal/activelist"
	"sporemachine/internal/commandexec"
	"sporemachine/internal/gossipsync"
	"sporemachine/internal/linkjournal"
	"sporemachine/internal/metrics"
	"sporemachine/internal/norn"
	"sporemachine/internal/passivegraph"
	"sporemachine/internal/rpcclient"
	"sporemachine/internal/spawncontrol"
	"sporemachine/internal/spawnproto"
	"sporemachine/internal/sporepb"
	"sporemachine/internal/storage"
)

// Config is what a node receives at startup, either from Primogenitor (first
// node) or from its parent's norn (every other node).
type Config struct {
	Genesis    *sporepb.Genesis
	Identity   string             // UUID given by the parent's norn or by Primogenitor
	ParentID   string             // empty for a node started directly by Primogenitor
	PrivateKey ed25519.PrivateKey // from node.key in the working directory
	ParentLeaf *sporepb.Leaf      // from parent_leaf.pb; nil for the first node
	Host       string
	Port       int    // 0 = pick a free port
	Advertise  string // address other nodes use to reach this one; empty = the listen address (in Docker: machine name and port)
	DBPath     string
}

type Node struct {
	cfg Config

	store   *storage.Store
	journal *linkjournal.Journal
	graph   *passivegraph.Graph
	active  *activelist.List
	exec    *commandexec.Executor
	gossip  *gossipsync.GossipSync

	spawnCtl    *spawncontrol.Controller
	norn        *norn.Norn
	proposals   chan spawnproto.SpawnProposal
	completions chan spawnproto.SpawnCompleted
	signals     chan spawnproto.SpawnSignal

	metricsCollector *metrics.Collector

	ownerPublicKey ed25519.PublicKey

	selfAddress string
	listener    net.Listener
	grpcServer  *grpc.Server

	ctx    context.Context
	cancel context.CancelFunc

	terminateMu      sync.Mutex
	terminateHandled bool
}

// New wires the parts in dependency order: storage, key, journal,
// passive graph, active list, gossip, command exec, spawn control, norn,
// metrics.
func New(cfg Config, createdAtUTC string) (*Node, error) {
	if len(cfg.PrivateKey) != ed25519.PrivateKeySize {
		return nil, errors.New("node: no private key (node.key)")
	}
	if cfg.ParentLeaf != nil && cfg.ParentLeaf.GetBody().GetNodeId() != cfg.ParentID {
		return nil, fmt.Errorf("node: parent leaf is for %q, --parent-id is %q", cfg.ParentLeaf.GetBody().GetNodeId(), cfg.ParentID)
	}
	store, err := storage.Open(cfg.DBPath)
	if err != nil {
		return nil, fmt.Errorf("node: open storage: %w", err)
	}

	ownerPublicKey := ed25519.PublicKey(cfg.Genesis.GetOwnerPublicKey())

	lis, err := net.Listen("tcp", fmt.Sprintf("%s:%d", cfg.Host, cfg.Port))
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("node: listen: %w", err)
	}
	selfAddress := lis.Addr().String()
	if cfg.Advertise != "" {
		selfAddress = cfg.Advertise
	}

	ctx, cancel := context.WithCancel(context.Background())

	journal := linkjournal.New()
	var parent *passivegraph.Peer
	var links []string
	if pl := cfg.ParentLeaf; pl != nil {
		parent = &passivegraph.Peer{ID: pl.GetBody().GetNodeId(), Address: pl.GetBody().GetAddress()}
		links = []string{parent.ID}
	}
	graph, err := passivegraph.New(passivegraph.Config{
		Store:      store,
		Journal:    journal,
		SelfID:     cfg.Identity,
		Address:    selfAddress,
		ParentID:   cfg.ParentID,
		PrivateKey: cfg.PrivateKey,
		ParentLeaf: cfg.ParentLeaf,
		Links:      links,
	})
	if err != nil {
		cancel()
		_ = lis.Close()
		_ = store.Close()
		return nil, fmt.Errorf("node: %w", err)
	}
	active := activelist.New(activelist.Config{
		SelfID:           cfg.Identity,
		SelfAddress:      selfAddress,
		PrivateKey:       cfg.PrivateKey,
		Graph:            graph,
		Journal:          journal,
		Size:             cfg.Genesis.GetSpawnRules().GetActiveListSize(),
		ThresholdPercent: cfg.Genesis.GetSpawnRules().GetActiveThresholdPercent(),
		Parent:           parent,
	})
	exec := commandexec.New()
	gossip := gossipsync.New(ctx, store, active, graph, exec, ownerPublicKey)

	proposals := make(chan spawnproto.SpawnProposal)
	completions := make(chan spawnproto.SpawnCompleted)
	// Cap 1: spawn-control keeps only the latest pause/resume if norn is busy.
	signals := make(chan spawnproto.SpawnSignal, 1)
	spawnCtl := spawncontrol.New(active)
	n := norn.New(cfg.Genesis, cfg.Identity, graph, proposals, completions, signals)

	var metricsPublicKey [32]byte
	copy(metricsPublicKey[:], cfg.Genesis.GetMetricsEncryptionPublicKey())
	metricsCollector := metrics.New(cfg.Identity, createdAtUTC, cfg.ParentID, store, journal, exec, gossip, metricsPublicKey,
		metrics.IntervalFromGenesis(cfg.Genesis.GetMetricsIntervalSeconds()))

	nd := &Node{
		cfg:              cfg,
		store:            store,
		journal:          journal,
		graph:            graph,
		active:           active,
		exec:             exec,
		gossip:           gossip,
		spawnCtl:         spawnCtl,
		norn:             n,
		proposals:        proposals,
		completions:      completions,
		signals:          signals,
		metricsCollector: metricsCollector,
		ownerPublicKey:   ownerPublicKey,
		selfAddress:      selfAddress,
		listener:         lis,
		ctx:              ctx,
		cancel:           cancel,
	}
	nd.grpcServer = grpc.NewServer()
	sporepb.RegisterNodeServiceServer(nd.grpcServer, &server{Node: nd})
	return nd, nil
}

// maxGoroutineRestarts is how many times a crashed persistent goroutine is
// restarted before the whole node gives up and shuts down.
const maxGoroutineRestarts = 3

func (n *Node) Run() error {
	giveUp := n.Shutdown
	go runSupervised(n.ctx, "activelist-ping", n.active.RunPing, giveUp)
	go runSupervised(n.ctx, "activelist-search", n.active.RunSearch, giveUp)
	go runSupervised(n.ctx, "passivegraph-heartbeat", n.graph.RunHeartbeat, giveUp)
	go runSupervised(n.ctx, "passivegraph-cleanup", n.graph.RunCleanup, giveUp)
	go runSupervised(n.ctx, "gossipsync", n.gossip.Run, giveUp)
	go runSupervised(n.ctx, "spawncontrol", func(ctx context.Context) {
		n.spawnCtl.Run(ctx, n.proposals, n.completions, n.signals)
	}, giveUp)
	go runSupervised(n.ctx, "norn", n.norn.Run, giveUp)
	go runSupervised(n.ctx, "metrics", n.metricsCollector.Run, giveUp)

	log.Printf("node: listening on %s (identity=%s)", n.selfAddress, n.cfg.Identity)
	return n.grpcServer.Serve(n.listener)
}

// runSupervised runs fn(ctx) and restarts it on panic, up to maxGoroutineRestarts
// times. A normal return (ctx cancelled, node shutting down) is not a crash and
// is not restarted. If fn keeps panicking after all restarts are used up, onGiveUp
// is called once so the whole node shuts down instead of running with a dead part.
func runSupervised(ctx context.Context, name string, fn func(context.Context), onGiveUp func()) {
	for attempt := 1; ; attempt++ {
		if !runOnceRecovering(ctx, name, fn) {
			return // fn returned normally — ctx was cancelled, nothing to restart
		}
		if ctx.Err() != nil {
			return // shutting down anyway, don't restart into a cancelled context
		}
		if attempt > maxGoroutineRestarts {
			log.Printf("node: %s panicked %d times, giving up — shutting down node", name, attempt)
			onGiveUp()
			return
		}
		log.Printf("node: %s panicked (restart %d/%d)", name, attempt, maxGoroutineRestarts)
	}
}

// runOnceRecovering runs fn(ctx) once, recovering a panic. It reports whether
// fn panicked (true) as opposed to returning normally (false).
func runOnceRecovering(ctx context.Context, name string, fn func(context.Context)) (panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("node: %s panic: %v", name, r)
			panicked = true
		}
	}()
	fn(ctx)
	return false
}

// Shutdown is abrupt, not graceful: cancel, stop, close, in that order,
// without waiting for anything in flight.
func (n *Node) Shutdown() {
	n.cancel()
	n.grpcServer.Stop()
	_ = n.store.Close()
}

// The methods below exist only so integration tests can observe/drive a real
// Node without waiting on production tickers (30s gossip round, 3min metrics
// cycle) or reaching into unexported fields. Not called by production code.

// Address returns the address this node actually listens on (Port:0 in
// Config picks one dynamically, so callers must read it back).
func (n *Node) Address() string { return n.selfAddress }

// Identity returns the node's UUID.
func (n *Node) Identity() string { return n.cfg.Identity }

// IsNeighbour reports whether id is in this node's active list.
func (n *Node) IsNeighbour(id string) bool { return n.active.IsNeighbour(id) }

// Neighbours returns the active list.
func (n *Node) Neighbours() []passivegraph.Peer { return n.active.Neighbours() }

// Graph exposes the passive graph to tests.
func (n *Node) Graph() *passivegraph.Graph { return n.graph }

// Journal exposes the link journal to tests.
func (n *Node) Journal() *linkjournal.Journal { return n.journal }

// TriggerPing pings every neighbour once, now.
func (n *Node) TriggerPing() { n.active.PingAll(n.ctx) }

// TriggerSearch makes one search step now.
func (n *Node) TriggerSearch() { n.active.SearchStep(n.ctx) }

// AddChildForTest does what SpawnCompleted does in production.
func (n *Node) AddChildForTest(id, addr string) { n.active.AddChild(n.ctx, id, addr) }

// SetTimingForTest shortens ping, search, heartbeat and cleanup intervals.
// Call before Run.
func (n *Node) SetTimingForTest(ping, search, heartbeat, cleanup time.Duration) {
	n.active.SetTimingForTest(ping, search)
	n.graph.SetTimingForTest(heartbeat, cleanup)
}

// TriggerGossipRound runs one gossip/Merkle round immediately.
func (n *Node) TriggerGossipRound() { n.gossip.TriggerRound(n.ctx) }

// TriggerMetricsCycle runs one metrics collection cycle immediately.
func (n *Node) TriggerMetricsCycle() { n.metricsCollector.Cycle() }

// TestAllMetricsObjectIDs returns every object ID currently in this node's
// metrics tree, by scanning all 256 leaf groups — there is no production RPC
// to list tree contents (a real Chronicle/peer only ever asks for specific
// IDs it already learned about via Merkle sync).
func (n *Node) TestAllMetricsObjectIDs() [][]byte {
	var all [][]byte
	for g := 0; g < 256; g++ {
		ids, err := n.store.LeafGroupIDs(storage.TreeMetrics, byte(g))
		if err != nil {
			continue
		}
		all = append(all, ids...)
	}
	return all
}

// initiateTermination fans the terminate request out to every active
// neighbour (the graph is built from active lists, so the wave reaches
// everyone connected without sending to nodes that may be gone),
// waits for acks (bounded so an unresponsive peer can't hang this forever),
// then shuts down.
func (n *Node) initiateTermination(req *sporepb.TerminateRequest) {
	var wg sync.WaitGroup
	for _, p := range n.active.Neighbours() {
		addr := p.Address
		wg.Add(1)
		go func(addr string) {
			defer wg.Done()
			client, conn, err := rpcclient.Dial(addr)
			if err != nil {
				return
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = client.SubmitTerminate(ctx, req)
		}(addr)
	}
	wg.Wait()
	n.Shutdown()
}
