// Package passivegraph keeps the passive graph: one signed leaf per known
// node (its address, key and active links), synced with active neighbours by
// a version map. Leaves that stop growing for 5 heartbeats are removed and get
// a tombstone, which is also written to the link journal so Chronicle can see
// the death.
package passivegraph

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/linkjournal"
	"sporemachine/internal/sporepb"
	"sporemachine/internal/storage"
)

const (
	// HeartbeatInterval: the owner bumps its leaf version this often even
	// when nothing changed, so a growing version means the node is alive.
	HeartbeatInterval = 3 * time.Minute
	// deadAfterHeartbeats: a leaf is dead after this many missed heartbeats,
	// measured by the local clock (no clock sync between nodes needed).
	deadAfterHeartbeats = 5
	// cleanupInterval is how often leaves are checked for death.
	cleanupInterval = 30 * time.Second
)

// Peer is what activelist needs to contact a node.
type Peer struct {
	ID      string
	Address string
}

type tombstone struct {
	version int64
	at      time.Time
}

// Config is what the graph gets at node start.
type Config struct {
	Store      *storage.Store
	Journal    *linkjournal.Journal
	SelfID     string
	Address    string
	ParentID   string // empty for the first node
	PrivateKey ed25519.PrivateKey
	ParentLeaf *sporepb.Leaf // the parent's leaf from parent_leaf.pb; nil for the first node
	Links      []string      // initial active links: [parent] for a child, none for the first node
}

// Graph owns all leaves, growth times and tombstones under one mutex. Lock
// order across the node: activelist.List -> Graph -> linkjournal.Journal;
// Graph never calls activelist.
type Graph struct {
	mu sync.Mutex

	store   *storage.Store
	journal *linkjournal.Journal
	selfID  string
	priv    ed25519.PrivateKey

	leaves     map[string]*sporepb.Leaf
	lastGrowth map[string]time.Time
	tombstones map[string]tombstone

	now               func() time.Time
	heartbeatInterval time.Duration
	cleanupInterval   time.Duration
	deadAfter         time.Duration
}

// New puts the parent's leaf (if any) into the graph and creates the node's
// own leaf at version 1.
func New(cfg Config) (*Graph, error) {
	if len(cfg.PrivateKey) != ed25519.PrivateKeySize {
		return nil, errors.New("passivegraph: bad private key")
	}
	g := &Graph{
		store:             cfg.Store,
		journal:           cfg.Journal,
		selfID:            cfg.SelfID,
		priv:              cfg.PrivateKey,
		leaves:            make(map[string]*sporepb.Leaf),
		lastGrowth:        make(map[string]time.Time),
		tombstones:        make(map[string]tombstone),
		now:               time.Now,
		heartbeatInterval: HeartbeatInterval,
		cleanupInterval:   cleanupInterval,
		deadAfter:         deadAfterHeartbeats * HeartbeatInterval,
	}
	if cfg.ParentLeaf != nil && !g.Accept(cfg.ParentLeaf) {
		return nil, errors.New("passivegraph: parent leaf rejected")
	}
	body := &sporepb.LeafBody{
		NodeId:    cfg.SelfID,
		Address:   cfg.Address,
		ParentId:  cfg.ParentID,
		PublicKey: cfg.PrivateKey.Public().(ed25519.PublicKey),
		Version:   1,
		Links:     sortedCopy(cfg.Links),
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.storeOwnLocked(body); err != nil {
		return nil, err
	}
	return g, nil
}

// SetTimingForTest shortens heartbeat, cleanup and death timeouts.
func (g *Graph) SetTimingForTest(heartbeat, cleanup time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.heartbeatInterval = heartbeat
	g.cleanupInterval = cleanup
	g.deadAfter = deadAfterHeartbeats * heartbeat
}

// SignBody signs the deterministic serialization of a leaf body.
func SignBody(priv ed25519.PrivateKey, body *sporepb.LeafBody) ([]byte, error) {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(body)
	if err != nil {
		return nil, err
	}
	return ed25519.Sign(priv, raw), nil
}

// VerifyLeaf checks a leaf's signature with pub.
func VerifyLeaf(pub ed25519.PublicKey, leaf *sporepb.Leaf) bool {
	if len(pub) != ed25519.PublicKeySize {
		return false
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(leaf.GetBody())
	if err != nil {
		return false
	}
	return ed25519.Verify(pub, raw, leaf.GetSignature())
}

func (g *Graph) storeOwnLocked(body *sporepb.LeafBody) error {
	sig, err := SignBody(g.priv, body)
	if err != nil {
		return err
	}
	leaf := &sporepb.Leaf{Body: body, Signature: sig}
	// Memory is the truth (a node never restarts in place, so bbolt is not
	// read back): the own leaf always follows the active list even if the
	// bbolt write fails.
	g.leaves[g.selfID] = leaf
	g.lastGrowth[g.selfID] = g.now()
	return g.persistLocked(leaf)
}

func (g *Graph) persistLocked(leaf *sporepb.Leaf) error {
	raw, err := proto.Marshal(leaf)
	if err != nil {
		return err
	}
	if err := g.store.PutLeaf(leaf.GetBody().GetNodeId(), raw); err != nil {
		return fmt.Errorf("passivegraph: store leaf: %w", err)
	}
	return nil
}

// bumpOwnLocked raises the own leaf version, optionally with new links.
func (g *Graph) bumpOwnLocked(links []string, setLinks bool) {
	own := proto.Clone(g.leaves[g.selfID].GetBody()).(*sporepb.LeafBody)
	own.Version++
	if setLinks {
		own.Links = sortedCopy(links)
	}
	if err := g.storeOwnLocked(own); err != nil {
		log.Printf("passivegraph: update own leaf: %v", err)
	}
}

// SetLinks publishes a new active list at once: version + 1, new signature.
// Called by activelist under its own lock.
func (g *Graph) SetLinks(links []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bumpOwnLocked(links, true)
}

// Heartbeat bumps the own leaf version without changing it otherwise.
func (g *Graph) Heartbeat() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.bumpOwnLocked(nil, false)
}

// Accept is the single intake path for a foreign leaf, from any source
// (gossip, PushLeaves, sender_leaf in Befriend, parent leaf, birth leaf). It
// reports whether the leaf was stored.
func (g *Graph) Accept(leaf *sporepb.Leaf) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.acceptLocked(leaf)
}

func (g *Graph) acceptLocked(leaf *sporepb.Leaf) bool {
	body := leaf.GetBody()
	id := body.GetNodeId()
	if id == "" || id == g.selfID {
		return false
	}
	existing, have := g.leaves[id]
	if body.GetVersion() > 0 {
		key := ed25519.PublicKey(body.GetPublicKey())
		if have {
			// The key never changes during a node's life; otherwise anyone
			// could take over a known node_id.
			oldKey := existing.GetBody().GetPublicKey()
			if string(oldKey) != string(key) {
				return false
			}
		}
		if !VerifyLeaf(key, leaf) {
			return false
		}
	}
	// version 0 is the unsigned birth leaf: accepted without a check
	// (accepted risk: it can be forged; it is replaced by the child's first
	// signed leaf and is never a search candidate).
	ts, dead := g.tombstones[id]
	if dead && body.GetVersion() <= ts.version {
		return false
	}
	if have && body.GetVersion() <= existing.GetBody().GetVersion() {
		return false
	}
	stored := proto.Clone(leaf).(*sporepb.Leaf)
	if err := g.persistLocked(stored); err != nil {
		log.Printf("passivegraph: %v", err)
		return false
	}
	// The tombstone goes only once the leaf is really stored, so Chronicle
	// never sees a resurrection of a leaf that was not kept.
	if dead {
		delete(g.tombstones, id)
		g.journal.Append(sporepb.LinkEvent_TOMBSTONE_REMOVED, id, "")
	}
	g.leaves[id] = stored
	g.lastGrowth[id] = g.now()
	return true
}

// AddBirthLeaf records the unsigned version-0 leaf of a child this node is
// about to install; the child's private key is not kept here.
func (g *Graph) AddBirthLeaf(childID, address string, pub ed25519.PublicKey) bool {
	return g.Accept(&sporepb.Leaf{Body: &sporepb.LeafBody{
		NodeId:    childID,
		Address:   address,
		ParentId:  g.selfID,
		PublicKey: pub,
		Version:   0,
	}})
}

// OwnLeaf returns a copy of the node's current signed leaf.
func (g *Graph) OwnLeaf() *sporepb.Leaf {
	g.mu.Lock()
	defer g.mu.Unlock()
	return proto.Clone(g.leaves[g.selfID]).(*sporepb.Leaf)
}

// Leaf returns a copy of a stored leaf.
func (g *Graph) Leaf(id string) (*sporepb.Leaf, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	l, ok := g.leaves[id]
	if !ok {
		return nil, false
	}
	return proto.Clone(l).(*sporepb.Leaf), true
}

// HasTombstone reports whether id currently has a tombstone.
func (g *Graph) HasTombstone(id string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.tombstones[id]
	return ok
}

// PublicKey returns the key from id's leaf.
func (g *Graph) PublicKey(id string) (ed25519.PublicKey, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	l, ok := g.leaves[id]
	if !ok {
		return nil, false
	}
	return ed25519.PublicKey(l.GetBody().GetPublicKey()), true
}

// LinkCount is the number of links in id's leaf; it may lag by minutes.
func (g *Graph) LinkCount(id string) (int, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	l, ok := g.leaves[id]
	if !ok {
		return 0, false
	}
	return len(l.GetBody().GetLinks()), true
}

// LeafCount counts every leaf, including dead ones not yet removed and the
// own leaf.
func (g *Graph) LeafCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.leaves)
}

// Peers lists every leaf except the own one and those in exclude.
func (g *Graph) Peers(exclude map[string]bool) []Peer {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []Peer
	for id, l := range g.leaves {
		if id == g.selfID || exclude[id] {
			continue
		}
		out = append(out, Peer{ID: id, Address: l.GetBody().GetAddress()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// LivePeers is Peers without version-0 birth leaves: a node whose own signed
// leaf has not arrived yet may not be running (its install can still fail),
// so it is no search candidate.
func (g *Graph) LivePeers(exclude map[string]bool) []Peer {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []Peer
	for id, l := range g.leaves {
		if id == g.selfID || exclude[id] || l.GetBody().GetVersion() == 0 {
			continue
		}
		out = append(out, Peer{ID: id, Address: l.GetBody().GetAddress()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// VersionMap is node_id -> version of every leaf, own included.
func (g *Graph) VersionMap() map[string]int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	m := make(map[string]int64, len(g.leaves))
	for id, l := range g.leaves {
		m[id] = l.GetBody().GetVersion()
	}
	return m
}

// Diff answers a peer's version map: leaves the peer lacks or has older, and
// node_ids the peer has newer or we lack — except those we hold a tombstone
// for with the same or a higher version, so dead leaves are not pulled back.
func (g *Graph) Diff(remote map[string]int64) (newer []*sporepb.Leaf, wanted []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for id, l := range g.leaves {
		if v, ok := remote[id]; !ok || l.GetBody().GetVersion() > v {
			newer = append(newer, proto.Clone(l).(*sporepb.Leaf))
		}
	}
	for id, v := range remote {
		if id == g.selfID {
			continue
		}
		if ts, dead := g.tombstones[id]; dead && v <= ts.version {
			continue
		}
		if l, ok := g.leaves[id]; !ok || v > l.GetBody().GetVersion() {
			wanted = append(wanted, id)
		}
	}
	sort.Strings(wanted)
	return newer, wanted
}

// LeavesByID returns copies of the requested leaves we have.
func (g *Graph) LeavesByID(ids []string) []*sporepb.Leaf {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []*sporepb.Leaf
	for _, id := range ids {
		if l, ok := g.leaves[id]; ok {
			out = append(out, proto.Clone(l).(*sporepb.Leaf))
		}
	}
	return out
}

// RunHeartbeat is one persistent goroutine: bump the own leaf every heartbeat
// interval.
func (g *Graph) RunHeartbeat(ctx context.Context) {
	g.mu.Lock()
	interval := g.heartbeatInterval
	g.mu.Unlock()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			g.Heartbeat()
		}
	}
}

// RunCleanup is one persistent goroutine: remove leaves that stopped growing.
func (g *Graph) RunCleanup(ctx context.Context) {
	g.mu.Lock()
	interval := g.cleanupInterval
	g.mu.Unlock()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			g.Cleanup()
		}
	}
}

// Cleanup removes every foreign leaf whose version has not grown for more
// than 5 heartbeats, sets a tombstone and writes it to the journal with the
// last growth time. The active list is not touched here: only ping removes
// neighbours.
func (g *Graph) Cleanup() {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	for id, l := range g.leaves {
		if id == g.selfID {
			continue
		}
		last := g.lastGrowth[id]
		if now.Sub(last) <= g.deadAfter {
			continue
		}
		if err := g.store.DeleteLeaf(id); err != nil {
			log.Printf("passivegraph: delete leaf %s: %v", id, err)
			continue
		}
		delete(g.leaves, id)
		delete(g.lastGrowth, id)
		g.tombstones[id] = tombstone{version: l.GetBody().GetVersion(), at: now}
		g.journal.Append(sporepb.LinkEvent_TOMBSTONE, id, "last_seen="+last.UTC().Format(time.RFC3339))
	}
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}
