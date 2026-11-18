// Package scheduler is the biome's single persistent goroutine. It owns the
// queue of norns and the machine list, runs the scenario's events on time,
// and hands out offers at the moments the scenario sets
// (structure/d2/5.1_sporebiome.md, sections 5, 6 and 8).
//
// Other goroutines (the gRPC handlers of spawnrpc and the short goroutines
// that wait for an answer) only post messages to the inbox; they never touch
// the state.
package scheduler

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"sporemachine/internal/sporebiome/collect"
	"sporemachine/internal/sporebiome/machines"
	"sporemachine/internal/sporebiome/scenario"
	"sporemachine/internal/sporepb"
)

// Docker is what the scheduler needs from dockerctl.
type Docker interface {
	StopMachine(ctx context.Context, name string) error
	Connect(ctx context.Context, network, machine string) error
	Disconnect(ctx context.Context, network, machine string) error
}

// Collector runs one Chronicle collection (internal/sporebiome/collect).
type Collector interface {
	Collect(ctx context.Context, label string, nodes []string) error
}

// Norn is one connected norn. Send writes a message into its stream; it is
// only called from a short goroutine, so a slow stream cannot stall the timeline.
type Norn struct {
	ID   uint64
	Send func(*sporepb.BiomeMessage) error
}

// Config is everything the scheduler needs to start.
type Config struct {
	Scenario  *scenario.Scenario
	Machines  *machines.List
	Docker    Docker
	Collector Collector // runs collect_chronicle; nil = such events are skipped
	NodePort  int       // port every node listens on inside its machine
	CommonNet string    // name of the common Docker network
	Inbox     int       // capacity of the inbox channel (default 256)
}

type nornState struct {
	machine string // the norn's own machine, from its Ready
	n       *Norn
	queued  bool
	offered bool
	paused  bool
}

type outcome int

const (
	outcomeConfirm outcome = iota
	outcomeDecline
	outcomeTimeout
)

type answer struct {
	confirm bool
	reason  string
}

type pendingOffer struct {
	offerID string
	norn    uint64
	machine string
	answers chan answer
}

type Scheduler struct {
	cfg   Config
	inbox chan any

	// State below is touched by the scheduler goroutine only.
	norns   map[uint64]*nornState
	queue   []uint64
	pending map[string]*pendingOffer
	nextOf  int
	offers  uint64 // offer counter
	bg      sync.WaitGroup

	eventRNG *rand.Rand // chooses targets of events: same seed, same targets
	spawnRNG *rand.Rand // gaps between birth opportunities
	pickRNG  *rand.Rand // machine given in an offer
	nodeRNG  *rand.Rand // order of nodes a Chronicle collection asks
}

func New(cfg Config) *Scheduler {
	if cfg.Inbox <= 0 {
		cfg.Inbox = 256
	}
	seed := uint64(cfg.Scenario.Seed)
	return &Scheduler{
		cfg:      cfg,
		inbox:    make(chan any, cfg.Inbox),
		norns:    make(map[uint64]*nornState),
		pending:  make(map[string]*pendingOffer),
		eventRNG: rand.New(rand.NewPCG(seed, 1)),
		spawnRNG: rand.New(rand.NewPCG(seed, 2)),
		pickRNG:  rand.New(rand.NewPCG(seed, 3)),
		nodeRNG:  rand.New(rand.NewPCG(seed, 4)),
	}
}

// Messages posted by other goroutines.
type (
	msgAttach struct{ n *Norn }
	msgDetach struct{ id uint64 }
	msgReady  struct {
		id      uint64
		machine string
	}
	msgPause  struct{ id uint64 }
	msgAnswer struct {
		from    uint64
		offerID string
		a       answer
	}
	msgOutcome struct {
		offerID string
		o       outcome
	}
)

func (s *Scheduler) post(ctx context.Context, m any) {
	select {
	case s.inbox <- m:
	case <-ctx.Done():
	}
}

// Attach registers a norn whose stream just opened. The norn does not stand
// in the queue until it sends Ready.
func (s *Scheduler) Attach(ctx context.Context, n *Norn) { s.post(ctx, msgAttach{n}) }

// Detach removes a norn whose stream closed.
func (s *Scheduler) Detach(ctx context.Context, id uint64) { s.post(ctx, msgDetach{id}) }

// Ready puts the norn at the end of the queue. machine is the norn's own
// machine: a Ready from a machine that already has an older stream replaces
// that stream (the norn reconnected and the old stream is a dead one).
func (s *Scheduler) Ready(ctx context.Context, id uint64, machine string) {
	s.post(ctx, msgReady{id, machine})
}

// Wait blocks until the goroutines that talk to Docker or wait for answers
// have finished. Call it after Run returned and its context was cancelled.
func (s *Scheduler) Wait() { s.bg.Wait() }

// Pause takes the norn out of the queue until its next Ready.
func (s *Scheduler) Pause(ctx context.Context, id uint64) { s.post(ctx, msgPause{id}) }

// Confirm and Decline are the norn's answer to an offer.
func (s *Scheduler) Confirm(ctx context.Context, id uint64, offerID string) {
	s.post(ctx, msgAnswer{id, offerID, answer{confirm: true}})
}

func (s *Scheduler) Decline(ctx context.Context, id uint64, offerID, reason string) {
	s.post(ctx, msgAnswer{id, offerID, answer{reason: reason}})
}

// Run is the scheduler loop. It returns when ctx is done. Time of the
// scenario starts now.
func (s *Scheduler) Run(ctx context.Context) {
	start := time.Now()
	timeline := s.cfg.Scenario.Timeline()

	var eventTimer <-chan time.Time
	var et *time.Timer
	armEvent := func() {
		if s.nextOf >= len(timeline) {
			eventTimer = nil
			return
		}
		d := time.Until(start.Add(timeline[s.nextOf].At))
		if et == nil {
			et = time.NewTimer(d)
		} else {
			et.Reset(d)
		}
		eventTimer = et.C
	}
	armEvent()
	defer func() {
		if et != nil {
			et.Stop()
		}
	}()

	spawnTimer := time.NewTimer(s.spawnGap())
	defer spawnTimer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-eventTimer:
			// All events due now run in file order.
			for s.nextOf < len(timeline) && !time.Now().Before(start.Add(timeline[s.nextOf].At)) {
				s.applyEvent(ctx, timeline[s.nextOf])
				s.nextOf++
			}
			armEvent()
		case <-spawnTimer.C:
			s.opportunity(ctx)
			spawnTimer.Reset(s.spawnGap())
		case m := <-s.inbox:
			s.handle(ctx, m)
		}
	}
}

func (s *Scheduler) spawnGap() time.Duration {
	r := s.cfg.Scenario.Spawning.Every
	if r.Max <= r.Min {
		return r.Min
	}
	return r.Min + time.Duration(s.spawnRNG.Int64N(int64(r.Max-r.Min)+1))
}

func (s *Scheduler) handle(ctx context.Context, m any) {
	switch m := m.(type) {
	case msgAttach:
		s.norns[m.n.ID] = &nornState{n: m.n}
	case msgDetach:
		s.dropNorn(m.id)
	case msgReady:
		if st := s.norns[m.id]; st != nil {
			if m.machine != "" {
				for otherID, other := range s.norns {
					if otherID != m.id && other.machine == m.machine {
						s.dropNorn(otherID)
					}
				}
				st.machine = m.machine
			}
			st.paused = false
			s.enqueue(st)
		}
	case msgPause:
		if st := s.norns[m.id]; st != nil {
			st.paused = true
			s.dequeue(m.id)
		}
	case msgAnswer:
		// A late answer finds no waiting goroutine and is dropped; an answer
		// from a norn the offer was not made to is dropped too.
		if p := s.pending[m.offerID]; p != nil && p.norn == m.from {
			select {
			case p.answers <- m.a:
			default:
			}
		}
	case msgOutcome:
		s.finishOffer(m)
	}
}

func (s *Scheduler) enqueue(st *nornState) {
	if st.queued || st.offered {
		return
	}
	st.queued = true
	s.queue = append(s.queue, st.n.ID)
}

func (s *Scheduler) dequeue(id uint64) {
	st := s.norns[id]
	if st == nil || !st.queued {
		return
	}
	st.queued = false
	for i, q := range s.queue {
		if q == id {
			s.queue = append(s.queue[:i], s.queue[i+1:]...)
			return
		}
	}
}

// dropNorn forgets a norn whose stream closed. An offer still open for it is
// settled at once as not taken, so its machine is not held until the timeout.
func (s *Scheduler) dropNorn(id uint64) {
	s.dequeue(id)
	delete(s.norns, id)
	for offerID, p := range s.pending {
		if p.norn == id {
			delete(s.pending, offerID)
			if machine := s.cfg.Machines.Get(p.machine); machine != nil {
				machine.Reserved = false
				// A Confirm that already arrived stands: the norn may be installing.
				select {
				case a := <-p.answers:
					if a.confirm {
						machine.Given = true
					}
				default:
				}
			}
		}
	}
}

// opportunity gives per_opportunity norns from the head of the queue an
// offer each, if there are free machines. An opportunity with an empty queue
// or no free machine is simply lost.
func (s *Scheduler) opportunity(ctx context.Context) {
	for i := 0; i < s.cfg.Scenario.Spawning.PerOpportunity; i++ {
		if len(s.queue) == 0 {
			return
		}
		machine := s.cfg.Machines.PickFree(s.pickRNG)
		if machine == nil {
			return
		}
		id := s.queue[0]
		s.queue = s.queue[1:]
		st := s.norns[id]
		st.queued = false
		st.offered = true
		machine.Reserved = true
		s.makeOffer(ctx, st, machine)
	}
}

func (s *Scheduler) makeOffer(ctx context.Context, st *nornState, machine *machines.Machine) {
	s.offers++
	offerID := "o-" + strconv.FormatUint(s.offers, 10)
	timeout := s.cfg.Scenario.Spawning.DecisionTimeout.D
	p := &pendingOffer{offerID: offerID, norn: st.n.ID, machine: machine.Name, answers: make(chan answer, 1)}
	s.pending[offerID] = p

	offer := &sporepb.Offer{
		OfferId:           offerID,
		Machine:           machine.Name,
		Address:           fmt.Sprintf("%s:%d", machine.Name, s.cfg.NodePort),
		DecisionTimeoutMs: timeout.Milliseconds(),
	}
	send := st.n.Send
	// Short-lived goroutine: sends the offer, waits for the answer or the
	// timeout, reports the outcome to the scheduler, and ends.
	// The deadline starts before the send, so it is never later than the
	// norn's own (which starts on receipt).
	deadline := time.Now().Add(timeout)
	s.bg.Add(1)
	go func() {
		defer s.bg.Done()
		if err := send(&sporepb.BiomeMessage{Body: &sporepb.BiomeMessage_Offer{Offer: offer}}); err != nil {
			s.post(ctx, msgOutcome{offerID, outcomeDecline})
			return
		}
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		select {
		case a := <-p.answers:
			if a.confirm {
				s.post(ctx, msgOutcome{offerID, outcomeConfirm})
			} else {
				s.post(ctx, msgOutcome{offerID, outcomeDecline})
			}
		case <-timer.C:
			s.post(ctx, msgOutcome{offerID, outcomeTimeout})
		case <-ctx.Done():
		}
	}()
}

// finishOffer settles an offer: after Confirm the machine is given, otherwise
// it is free again; the norn goes to the end of the queue either way, unless
// it paused meanwhile (it got its turn, the next one comes after everybody).
func (s *Scheduler) finishOffer(m msgOutcome) {
	p := s.pending[m.offerID]
	if p == nil {
		return
	}
	delete(s.pending, m.offerID)
	// A Confirm that reached the inbox just before the timer fired is honoured.
	if m.o == outcomeTimeout {
		select {
		case a := <-p.answers:
			if a.confirm {
				m.o = outcomeConfirm
			}
		default:
		}
	}
	if machine := s.cfg.Machines.Get(p.machine); machine != nil {
		machine.Reserved = false
		if m.o == outcomeConfirm {
			machine.Given = true
		}
	}
	if st := s.norns[p.norn]; st != nil {
		st.offered = false
		if !st.paused {
			s.enqueue(st)
		}
	}
	if m.o != outcomeConfirm {
		log.Printf("sporebiome: offer %s for %s not taken (%s)", m.offerID, p.machine, [...]string{"confirm", "decline", "timeout"}[m.o])
	}
}

// applyEvent runs one scenario event. Docker calls go to short goroutines so a
// slow call does not move the timeline.
func (s *Scheduler) applyEvent(ctx context.Context, a scenario.Action) {
	switch a.Kind {
	case scenario.KindStopMachine:
		targets := s.cfg.Machines.Targets(s.eventRNG, a.Target)
		var names []string
		for _, m := range targets {
			if m.Stopped {
				continue // nothing changes on a machine that is already stopped
			}
			m.Stopped = true
			names = append(names, m.Name)
		}
		log.Printf("sporebiome: stop_machine on %v", names)
		for _, name := range names {
			s.bg.Add(1)
			go func() {
				defer s.bg.Done()
				if err := s.cfg.Docker.StopMachine(ctx, name); err != nil {
					log.Printf("sporebiome: %v", err)
				}
			}()
		}
	case scenario.KindPartition:
		log.Printf("sporebiome: partition for %s", a.For)
		s.cut(ctx, a.For)
	case scenario.KindCollectChronicle:
		if s.cfg.Collector == nil {
			log.Printf("sporebiome: collect_chronicle skipped: no collector")
			return
		}
		label := collect.Label(a.At)
		nodes := s.CollectNodes()
		log.Printf("sporebiome: collect_chronicle %s", label)
		s.bg.Add(1)
		go func() {
			defer s.bg.Done()
			// A failed collection mid-run loses only its own data; the run goes on.
			if err := s.cfg.Collector.Collect(ctx, label, nodes); err != nil {
				log.Printf("sporebiome: %v", err)
			}
		}()
	}
}

// CollectNodes lists the machines a Chronicle collection may ask, in the
// order to try them: given to a norn and not stopped, shuffled by their own
// generator from seed. Call it from the scheduler goroutine, or after Run
// returned.
func (s *Scheduler) CollectNodes() []string {
	var names []string
	for _, m := range s.cfg.Machines.All() {
		if m.Given && !m.Stopped {
			names = append(names, m.Name)
		}
	}
	s.nodeRNG.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
	return names
}

// cut disconnects every machine from the common network, so zones lose each
// other while each zone keeps its own network, and reconnects them after d.
func (s *Scheduler) cut(ctx context.Context, d time.Duration) {
	all := s.cfg.Machines.All()
	names := make([]string, 0, len(all))
	for _, m := range all {
		if !m.Stopped {
			names = append(names, m.Name)
		}
	}
	s.bg.Add(1)
	go func() {
		defer s.bg.Done()
		for _, name := range names {
			if err := s.cfg.Docker.Disconnect(ctx, s.cfg.CommonNet, name); err != nil {
				log.Printf("sporebiome: %v", err)
			}
		}
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return
		}
		for _, name := range names {
			if err := s.cfg.Docker.Connect(ctx, s.cfg.CommonNet, name); err != nil {
				log.Printf("sporebiome: %v", err)
			}
		}
		log.Printf("sporebiome: partition healed")
	}()
}
