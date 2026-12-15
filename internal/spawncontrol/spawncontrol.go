// Package spawncontrol decides whether to agree to norn's spawn proposal and
// tells norn when to pause and when to resume. A node agrees while its active
// list has a free slot; a child becomes an ordinary active neighbour.
package spawncontrol

import (
	"context"
	"time"

	"sporemachine/internal/spawnproto"
)

// defaultCheckInterval is how often the free slot is re-checked, so a slot
// freed by ping is noticed while norn is paused.
const defaultCheckInterval = 5 * time.Second

// Slots is the part of activelist that spawn control needs.
type Slots interface {
	HasFreeSlot() bool
	AddChild(ctx context.Context, id, addr string)
}

type Controller struct {
	slots         Slots
	paused        bool // last signal sent to norn was SignalPause
	checkInterval time.Duration
}

func New(slots Slots) *Controller {
	return &Controller{slots: slots, checkInterval: defaultCheckInterval}
}

// Run is one persistent goroutine. Besides the two channels from norn it has
// a ticker that re-checks the free slot. signals receives only changes of
// state (pause, resume), and only the latest one is kept if norn is busy.
func (c *Controller) Run(ctx context.Context, proposals <-chan spawnproto.SpawnProposal, completions <-chan spawnproto.SpawnCompleted, signals chan spawnproto.SpawnSignal) {
	ticker := time.NewTicker(c.checkInterval)
	defer ticker.Stop()
	c.updateSignal(signals) // a node with a full list pauses from the start
	for {
		select {
		case <-ctx.Done():
			return
		case p := <-proposals:
			decision := spawnproto.SpawnDecision{Agree: c.slots.HasFreeSlot()}
			select {
			case p.Reply <- decision:
			case <-ctx.Done():
			}
		case done := <-completions:
			// The child becomes an active neighbour; AddChild re-checks the
			// slot and evicts if an incoming befriend took it meanwhile.
			c.slots.AddChild(ctx, done.CandidateID, done.Address)
			c.updateSignal(signals)
		case <-ticker.C:
			c.updateSignal(signals)
		}
	}
}

// updateSignal sends SignalPause when the list has no free slot and
// SignalResume when a slot frees up, once per change.
func (c *Controller) updateSignal(signals chan spawnproto.SpawnSignal) {
	full := !c.slots.HasFreeSlot()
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
