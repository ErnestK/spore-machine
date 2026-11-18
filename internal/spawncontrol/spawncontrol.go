// Package spawncontrol decides whether to agree to norn's spawn proposal and
// tells norn when to pause and when to resume.
package spawncontrol

import (
	"context"
	"time"

	"sporemachine/internal/membership"
	"sporemachine/internal/spawnproto"
	"sporemachine/internal/sporepb"
)

const (
	defaultMaxChildren = 5
	// defaultCheckInterval is how often the living-children count is
	// re-checked (interval TBD in structure/d2/3.7_node_spawn_control.md).
	defaultCheckInterval = 5 * time.Second
)

type Controller struct {
	genesis       *sporepb.Genesis
	ownGeneration int32
	mem           *membership.Membership
	selfAddress   string

	children      []string // addresses of every child norn has installed so far
	paused        bool     // last signal sent to norn was SignalPause
	checkInterval time.Duration
}

func New(genesis *sporepb.Genesis, ownGeneration int32, mem *membership.Membership, selfAddress string) *Controller {
	return &Controller{genesis: genesis, ownGeneration: ownGeneration, mem: mem, selfAddress: selfAddress, checkInterval: defaultCheckInterval}
}

// maxChildren is N, the number of living children this node keeps: a network
// parameter from Genesis.SpawnRules, set by Primogenitor.
func (c *Controller) maxChildren() int {
	if n := c.genesis.GetSpawnRules().GetMaxChildrenPerNode(); n > 0 {
		return int(n)
	}
	return defaultMaxChildren
}

// Run is one persistent goroutine. Besides the two channels from norn it has
// a ticker that re-counts living children, so a dead child is noticed even
// while norn is paused and sends no proposals. signals receives only changes
// of state (pause, resume), and only the latest one is kept if norn is busy.
func (c *Controller) Run(ctx context.Context, proposals <-chan spawnproto.SpawnProposal, completions <-chan spawnproto.SpawnCompleted, signals chan spawnproto.SpawnSignal) {
	ticker := time.NewTicker(c.checkInterval)
	defer ticker.Stop()
	c.updateSignal(signals) // a node already at the depth limit pauses from the start
	for {
		select {
		case <-ctx.Done():
			return
		case p := <-proposals:
			decision := c.decide()
			select {
			case p.Reply <- decision:
			case <-ctx.Done():
			}
		case done := <-completions:
			c.children = append(c.children, done.Address)
			// A fresh child is not in SWIM yet: learn it as ALIVE so it
			// counts as a living child until SWIM shows otherwise.
			c.mem.Learn([]string{done.Address})
			c.updateSignal(signals)
		case <-ticker.C:
			c.updateSignal(signals)
		}
	}
}

// updateSignal sends SignalPause when the node reaches N living children and
// SignalResume when it drops below N again, once per change.
func (c *Controller) updateSignal(signals chan spawnproto.SpawnSignal) {
	// A node whose child would exceed max_generation_depth never agrees, so
	// its norn must not stand in the biome's queue at all.
	full := c.aliveChildren() >= c.maxChildren() || c.depthExceeded()
	if full == c.paused {
		return
	}
	c.paused = full
	if full {
		sendLatest(signals, spawnproto.SignalPause)
	} else {
		sendLatest(signals, spawnproto.SignalResume)
	}
}

// sendLatest never blocks: if norn has not taken the previous signal yet, the
// old one is dropped, because only the current state matters. The controller
// is the only sender, so the loop terminates. A blocking send could deadlock
// with norn, which sends completions to the controller while it installs.
func sendLatest(ch chan spawnproto.SpawnSignal, s spawnproto.SpawnSignal) {
	for {
		select {
		case ch <- s:
			return
		default:
		}
		select {
		case <-ch:
		default:
		}
	}
}

// depthExceeded reports whether a child would be beyond max_generation_depth
// (0 means "unset", treated as no limit).
func (c *Controller) depthExceeded() bool {
	maxDepth := c.genesis.GetSpawnRules().GetMaxGenerationDepth()
	return maxDepth > 0 && c.ownGeneration+1 > maxDepth
}

func (c *Controller) aliveChildren() int {
	n := 0
	for _, addr := range c.children {
		if c.mem.IsAlive(addr) {
			n++
		}
	}
	return n
}

func (c *Controller) decide() spawnproto.SpawnDecision {
	if c.aliveChildren() >= c.maxChildren() {
		return spawnproto.SpawnDecision{Agree: false}
	}

	if c.depthExceeded() {
		return spawnproto.SpawnDecision{Agree: false}
	}
	// Include our own address even with no known peers yet, so the child has
	// someone to ping — otherwise a freshly-started node's first child could
	// never join (found by running the swarm live, not by a test).
	seedContacts := append([]string{c.selfAddress}, c.mem.AllAlivePeers()...)
	return spawnproto.SpawnDecision{Agree: true, SeedContacts: seedContacts}
}
