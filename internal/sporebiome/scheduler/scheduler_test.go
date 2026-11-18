package scheduler

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sporemachine/internal/sporebiome/machines"
	"sporemachine/internal/sporebiome/scenario"
	"sporemachine/internal/sporepb"
)

// fakeDocker records calls; StopMachine can fail or block.
type fakeDocker struct {
	mu           sync.Mutex
	stopped      []string
	disconnected []string
	connected    []string
	stopErr      error
	stopBlock    chan struct{} // when set, StopMachine waits for it or for ctx
}

func (f *fakeDocker) StopMachine(ctx context.Context, name string) error {
	if f.stopBlock != nil {
		select {
		case <-f.stopBlock:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = append(f.stopped, name)
	return f.stopErr
}

func (f *fakeDocker) Connect(_ context.Context, _, machine string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connected = append(f.connected, machine)
	return nil
}

func (f *fakeDocker) Disconnect(_ context.Context, _, machine string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disconnected = append(f.disconnected, machine)
	return nil
}

func (f *fakeDocker) snapshot() (stopped, disconnected, connected []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.stopped), slices.Clone(f.disconnected), slices.Clone(f.connected)
}

// fakeNorn collects the offers sent to it.
type fakeNorn struct {
	id      uint64
	offers  chan *sporepb.Offer
	sendErr error
}

func newFakeNorn(id uint64) *fakeNorn {
	return &fakeNorn{id: id, offers: make(chan *sporepb.Offer, 16)}
}

func (n *fakeNorn) handle() *Norn {
	return &Norn{ID: n.id, Send: func(m *sporepb.BiomeMessage) error {
		if n.sendErr != nil {
			return n.sendErr
		}
		n.offers <- m.GetOffer()
		return nil
	}}
}

func (n *fakeNorn) next(t *testing.T) *sporepb.Offer {
	t.Helper()
	select {
	case o := <-n.offers:
		return o
	case <-time.After(2 * time.Second):
		t.Fatalf("norn %d got no offer", n.id)
		return nil
	}
}

func (n *fakeNorn) none(t *testing.T) {
	t.Helper()
	select {
	case o := <-n.offers:
		t.Fatalf("norn %d got an unexpected offer %v", n.id, o)
	case <-time.After(50 * time.Millisecond):
	}
}

const baseYAML = `
name: t
seed: 5
spawning: {every: 1s-2s, decision_timeout: 5s}
machines:
  - {group: east, zone: a1, count: 2, class: mid}
  - {group: west, zone: a2, count: 3, class: mid, first: true}
`

func newSched(t *testing.T, yaml string, d Docker) (*Scheduler, *machines.List) {
	t.Helper()
	sc, err := scenario.Parse(strings.NewReader(yaml))
	if err != nil {
		t.Fatal(err)
	}
	list := machines.New(sc.Specs())
	return New(Config{Scenario: sc, Machines: list, Docker: d, NodePort: 7000, CommonNet: "common"}), list
}

// pump handles n messages from the inbox on the test goroutine; the scheduler
// is not running, so its state is used by one goroutine only.
func pump(t *testing.T, s *Scheduler, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case m := <-s.inbox:
			s.handle(context.Background(), m)
		case <-time.After(2 * time.Second):
			t.Fatalf("inbox had only %d of %d messages", i, n)
		}
	}
}

func attachReady(t *testing.T, s *Scheduler, ids ...uint64) map[uint64]*fakeNorn {
	t.Helper()
	norns := map[uint64]*fakeNorn{}
	for _, id := range ids {
		n := newFakeNorn(id)
		norns[id] = n
		s.Attach(context.Background(), n.handle())
		s.Ready(context.Background(), id, fmt.Sprintf("host-%d", id))
	}
	pump(t, s, 2*len(ids))
	return norns
}

func queueIDs(s *Scheduler) []uint64 { return slices.Clone(s.queue) }

func TestReadyQueuesOnceAndPauseLeaves(t *testing.T) {
	s, _ := newSched(t, baseYAML, &fakeDocker{})
	attachReady(t, s, 1, 2, 3)
	if got := queueIDs(s); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("queue = %v, want [1 2 3]", got)
	}
	s.Ready(context.Background(), 1, "host-1") // a second Ready must not queue twice
	pump(t, s, 1)
	if got := queueIDs(s); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("after a duplicate Ready queue = %v", got)
	}
	s.Pause(context.Background(), 2)
	pump(t, s, 1)
	if got := queueIDs(s); !slices.Equal(got, []uint64{1, 3}) {
		t.Fatalf("after Pause queue = %v, want [1 3]", got)
	}
	s.Ready(context.Background(), 2, "host-2")
	pump(t, s, 1)
	if got := queueIDs(s); !slices.Equal(got, []uint64{1, 3, 2}) {
		t.Fatalf("after Ready queue = %v, want 2 at the end: [1 3 2]", got)
	}
}

func TestUnknownNornMessagesAreIgnored(t *testing.T) {
	s, _ := newSched(t, baseYAML, &fakeDocker{})
	ctx := context.Background()
	s.Ready(ctx, 99, "h")
	s.Pause(ctx, 99)
	s.Detach(ctx, 99)
	s.Confirm(ctx, 99, "o-nope")
	s.Decline(ctx, 99, "o-nope", "x")
	pump(t, s, 5)
	if len(s.queue) != 0 || len(s.norns) != 0 {
		t.Errorf("state changed by messages of an unknown norn: queue=%v norns=%d", s.queue, len(s.norns))
	}
}

func TestOpportunityOffersHeadOfQueueAMachine(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	norns := attachReady(t, s, 1, 2)
	s.opportunity(context.Background())

	o := norns[1].next(t)
	norns[2].none(t)
	m := list.Get(o.GetMachine())
	if m == nil || m.Given || m.Name == "west-1" {
		t.Fatalf("offered machine %q is not a free machine", o.GetMachine())
	}
	if !m.Reserved {
		t.Error("offered machine is not marked reserved")
	}
	if want := fmt.Sprintf("%s:7000", o.GetMachine()); o.GetAddress() != want {
		t.Errorf("address = %q, want %q", o.GetAddress(), want)
	}
	if o.GetDecisionTimeoutMs() != 5000 || o.GetOfferId() == "" {
		t.Errorf("offer = %v", o)
	}
	if got := queueIDs(s); !slices.Equal(got, []uint64{2}) {
		t.Errorf("queue = %v, want [2]: the norn with an open offer is out of the queue", got)
	}
}

func TestOpportunityLostWithoutNornOrMachine(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	s.opportunity(context.Background()) // empty queue: nothing happens
	if len(s.pending) != 0 {
		t.Fatal("an offer was made with an empty queue")
	}
	norns := attachReady(t, s, 1)
	for _, m := range list.All() {
		m.Given = true
	}
	s.opportunity(context.Background())
	norns[1].none(t)
	if got := queueIDs(s); !slices.Equal(got, []uint64{1}) {
		t.Errorf("queue = %v: a norn must stay queued when no machine is free", got)
	}
}

func TestPerOpportunityTwoNornsTwoMachines(t *testing.T) {
	yaml := strings.Replace(baseYAML, "decision_timeout: 5s", "decision_timeout: 5s, per_opportunity: 2", 1)
	s, _ := newSched(t, yaml, &fakeDocker{})
	norns := attachReady(t, s, 1, 2, 3)
	s.opportunity(context.Background())
	a, b := norns[1].next(t), norns[2].next(t)
	if a.GetMachine() == b.GetMachine() {
		t.Errorf("two norns were offered the same machine %q", a.GetMachine())
	}
	norns[3].none(t)
}

func reply(t *testing.T, s *Scheduler, send func(), n int) {
	t.Helper()
	send()
	pump(t, s, n)
}

func TestConfirmGivesMachineAndRequeuesAtEnd(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	norns := attachReady(t, s, 1, 2)
	s.opportunity(context.Background())
	o := norns[1].next(t)

	// Confirm, then the short goroutine's outcome.
	reply(t, s, func() { s.Confirm(context.Background(), 1, o.GetOfferId()) }, 2)

	m := list.Get(o.GetMachine())
	if !m.Given || m.Reserved {
		t.Errorf("after Confirm: Given=%v Reserved=%v, want true/false", m.Given, m.Reserved)
	}
	if got := queueIDs(s); !slices.Equal(got, []uint64{2, 1}) {
		t.Errorf("queue = %v, want [2 1]: norn 1 goes to the end after its answer", got)
	}
	if len(s.pending) != 0 {
		t.Errorf("pending offers left: %d", len(s.pending))
	}
}

func TestDeclineFreesMachineAndRequeues(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	norns := attachReady(t, s, 1, 2)
	s.opportunity(context.Background())
	o := norns[1].next(t)
	reply(t, s, func() { s.Decline(context.Background(), 1, o.GetOfferId(), "no") }, 2)

	m := list.Get(o.GetMachine())
	if m.Given || m.Reserved {
		t.Errorf("after Decline: Given=%v Reserved=%v, want false/false", m.Given, m.Reserved)
	}
	if got := queueIDs(s); !slices.Equal(got, []uint64{2, 1}) {
		t.Errorf("queue = %v, want [2 1]", got)
	}
}

func TestTimeoutFreesMachineAndRequeues(t *testing.T) {
	yaml := strings.Replace(baseYAML, "decision_timeout: 5s", "decision_timeout: 30ms", 1)
	s, list := newSched(t, yaml, &fakeDocker{})
	norns := attachReady(t, s, 1)
	s.opportunity(context.Background())
	o := norns[1].next(t)
	pump(t, s, 1) // the timeout outcome

	if m := list.Get(o.GetMachine()); m.Given || m.Reserved {
		t.Errorf("after the timeout: Given=%v Reserved=%v", m.Given, m.Reserved)
	}
	if got := queueIDs(s); !slices.Equal(got, []uint64{1}) {
		t.Errorf("queue = %v, want [1]", got)
	}
}

func TestPauseDuringOfferKeepsNornOutOfQueue(t *testing.T) {
	s, _ := newSched(t, baseYAML, &fakeDocker{})
	norns := attachReady(t, s, 1)
	s.opportunity(context.Background())
	o := norns[1].next(t)
	s.Pause(context.Background(), 1)
	pump(t, s, 1)
	reply(t, s, func() { s.Decline(context.Background(), 1, o.GetOfferId(), "no") }, 2)
	if len(s.queue) != 0 {
		t.Errorf("queue = %v, want empty: the norn paused while it had an offer", s.queue)
	}
	s.Ready(context.Background(), 1, "host-1")
	pump(t, s, 1)
	if got := queueIDs(s); !slices.Equal(got, []uint64{1}) {
		t.Errorf("queue = %v after Ready, want [1]", got)
	}
}

func TestAnswersFromOthersAndUnknownOffersAreIgnored(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	norns := attachReady(t, s, 1, 2)
	s.opportunity(context.Background())
	o := norns[1].next(t)

	s.Confirm(context.Background(), 2, o.GetOfferId()) // wrong norn
	s.Decline(context.Background(), 2, o.GetOfferId(), "x")
	s.Confirm(context.Background(), 1, "o-unknown") // right norn, wrong offer
	pump(t, s, 3)

	m := list.Get(o.GetMachine())
	if m.Given || !m.Reserved {
		t.Errorf("foreign answers changed the machine: Given=%v Reserved=%v", m.Given, m.Reserved)
	}
	if len(s.pending) != 1 {
		t.Errorf("pending = %d, want the offer still open", len(s.pending))
	}
	select {
	case a := <-s.pending[o.GetOfferId()].answers:
		t.Errorf("an answer reached the waiting goroutine: %+v", a)
	default:
	}
}

func TestLateAnswerAfterSettlementChangesNothing(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	norns := attachReady(t, s, 1)
	s.opportunity(context.Background())
	o := norns[1].next(t)
	reply(t, s, func() { s.Decline(context.Background(), 1, o.GetOfferId(), "no") }, 2)

	s.Confirm(context.Background(), 1, o.GetOfferId()) // too late
	pump(t, s, 1)
	if m := list.Get(o.GetMachine()); m.Given {
		t.Error("a late Confirm gave a machine that was already released")
	}
}

func TestFinishOfferHonoursConfirmWaitingAtTimeout(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	m := list.Get("east-1")
	m.Reserved = true
	p := &pendingOffer{offerID: "o-1", norn: 1, machine: "east-1", answers: make(chan answer, 1)}
	p.answers <- answer{confirm: true}
	s.pending["o-1"] = p
	s.norns[1] = &nornState{n: &Norn{ID: 1}}

	s.finishOffer(msgOutcome{offerID: "o-1", o: outcomeTimeout})
	if !m.Given || m.Reserved {
		t.Errorf("Confirm queued before the timeout was lost: Given=%v Reserved=%v", m.Given, m.Reserved)
	}
}

func TestDetachFreesOpenOfferAtOnce(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	norns := attachReady(t, s, 1)
	s.opportunity(context.Background())
	o := norns[1].next(t)
	s.Detach(context.Background(), 1)
	pump(t, s, 1)

	if m := list.Get(o.GetMachine()); m.Reserved || m.Given {
		t.Errorf("machine still held after Detach: Reserved=%v Given=%v", m.Reserved, m.Given)
	}
	if len(s.pending) != 0 || len(s.norns) != 0 || len(s.queue) != 0 {
		t.Errorf("state left after Detach: pending=%d norns=%d queue=%v", len(s.pending), len(s.norns), s.queue)
	}
}

func TestDetachKeepsAConfirmThatAlreadyArrived(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	norns := attachReady(t, s, 1)
	s.opportunity(context.Background())
	o := norns[1].next(t)
	s.Confirm(context.Background(), 1, o.GetOfferId())
	pump(t, s, 1) // the answer reaches the waiting goroutine's channel
	time.Sleep(50 * time.Millisecond)
	s.Detach(context.Background(), 1)
	// The outcome message may arrive before or after Detach: handle all that is queued.
	for len(s.inbox) > 0 {
		pump(t, s, 1)
	}
	if m := list.Get(o.GetMachine()); !m.Given {
		t.Error("a Confirm that arrived before the stream closed was lost: the norn may be installing")
	}
}

func TestReadyFromSameMachineReplacesOlderStream(t *testing.T) {
	s, _ := newSched(t, baseYAML, &fakeDocker{})
	ctx := context.Background()
	old, fresh := newFakeNorn(1), newFakeNorn(2)
	s.Attach(ctx, old.handle())
	s.Ready(ctx, 1, "host-a")
	s.Attach(ctx, fresh.handle())
	s.Ready(ctx, 2, "host-a") // the same machine reconnected
	pump(t, s, 4)
	if _, ok := s.norns[1]; ok {
		t.Error("the older stream of the same machine is still registered")
	}
	if got := queueIDs(s); !slices.Equal(got, []uint64{2}) {
		t.Errorf("queue = %v, want [2]", got)
	}
}

func TestSendErrorCountsAsNotTaken(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	bad := newFakeNorn(1)
	bad.sendErr = errors.New("stream closed")
	s.Attach(context.Background(), bad.handle())
	s.Ready(context.Background(), 1, "host-1")
	pump(t, s, 2)
	s.opportunity(context.Background())
	pump(t, s, 1) // the outcome of the failed send
	for _, m := range list.All() {
		if m.Reserved {
			t.Errorf("machine %s still reserved after a failed send", m.Name)
		}
	}
	if got := queueIDs(s); !slices.Equal(got, []uint64{1}) {
		t.Errorf("queue = %v, want [1]", got)
	}
}

func TestSpawnGapWithinRangeAndDeterministic(t *testing.T) {
	gaps := func(seed int) []time.Duration {
		yaml := strings.Replace(baseYAML, "seed: 5", fmt.Sprintf("seed: %d", seed), 1)
		yaml = strings.Replace(yaml, "every: 1s-2s", "every: 10ms-500ms", 1)
		s, _ := newSched(t, yaml, &fakeDocker{})
		var out []time.Duration
		for i := 0; i < 30; i++ {
			g := s.spawnGap()
			if g < 10*time.Millisecond || g > 500*time.Millisecond {
				t.Fatalf("gap %v outside 10ms-500ms", g)
			}
			out = append(out, g)
		}
		return out
	}
	if a, b := gaps(1), gaps(1); !slices.Equal(a, b) {
		t.Error("same seed gave different gaps")
	}
	if a, b := gaps(1), gaps(2); slices.Equal(a, b) {
		t.Error("different seeds gave the same gaps")
	}
}

func TestSpawnGapFixedWhenBoundsEqual(t *testing.T) {
	yaml := strings.Replace(baseYAML, "every: 1s-2s", "every: 40ms-40ms", 1)
	s, _ := newSched(t, yaml, &fakeDocker{})
	if g := s.spawnGap(); g != 40*time.Millisecond {
		t.Errorf("gap = %v, want 40ms", g)
	}
}

func eventYAML(events string) string { return baseYAML + "events:\n" + events }

func TestApplyStopMachineMarksAtOnceEvenWhenDockerFails(t *testing.T) {
	d := &fakeDocker{stopErr: errors.New("daemon says no")}
	s, list := newSched(t, eventYAML("  - {at: 1ms, kind: stop_machine, target: {name: east-1}}\n"), d)
	ctx := context.Background()
	s.applyEvent(ctx, s.cfg.Scenario.Timeline()[0])
	if !list.Get("east-1").Stopped {
		t.Error("the machine is not marked stopped right after the event")
	}
	s.Wait()
	if stopped, _, _ := d.snapshot(); !slices.Equal(stopped, []string{"east-1"}) {
		t.Errorf("docker stopped %v, want [east-1]", stopped)
	}
	// A second stop of the same machine changes nothing and calls nothing.
	s.applyEvent(ctx, s.cfg.Scenario.Timeline()[0])
	s.Wait()
	if stopped, _, _ := d.snapshot(); len(stopped) != 1 {
		t.Errorf("an already stopped machine was stopped again: %v", stopped)
	}
}

func TestApplyStopMachineTargetsDeterministicBySeed(t *testing.T) {
	stoppedBy := func(seed int) []string {
		yaml := strings.Replace(baseYAML, "seed: 5", fmt.Sprintf("seed: %d", seed), 1)
		yaml += "events:\n  - {at: 1ms, kind: stop_machine, target: {share: 60%}}\n"
		d := &fakeDocker{}
		s, _ := newSched(t, yaml, d)
		s.applyEvent(context.Background(), s.cfg.Scenario.Timeline()[0])
		s.Wait()
		stopped, _, _ := d.snapshot()
		slices.Sort(stopped)
		return stopped
	}
	a := stoppedBy(11)
	if len(a) != 3 {
		t.Fatalf("share 60%% of 5 machines stopped %d, want 3", len(a))
	}
	if !slices.Equal(a, stoppedBy(11)) {
		t.Error("same seed stopped different machines")
	}
	diff := false
	for seed := 12; seed < 40 && !diff; seed++ {
		diff = !slices.Equal(a, stoppedBy(seed))
	}
	if !diff {
		t.Error("no other seed chose a different set of machines")
	}
}

func TestApplyPartitionCutsAllRunningAndHeals(t *testing.T) {
	d := &fakeDocker{}
	s, list := newSched(t, eventYAML("  - {at: 1ms, kind: partition, for: 60ms}\n"), d)
	list.Get("east-2").Stopped = true // a stopped machine is not part of a cut
	s.applyEvent(context.Background(), s.cfg.Scenario.Timeline()[0])
	s.Wait()
	_, disconnected, connected := d.snapshot()
	want := []string{"east-1", "west-1", "west-2", "west-3"}
	slices.Sort(disconnected)
	slices.Sort(connected)
	if !slices.Equal(disconnected, want) {
		t.Errorf("disconnected %v, want %v", disconnected, want)
	}
	if !slices.Equal(connected, want) {
		t.Errorf("reconnected %v, want %v", connected, want)
	}
}

func TestRunFiresEventsOnTimeWithPercentAndSurvivesSlowDocker(t *testing.T) {
	d := &fakeDocker{stopBlock: make(chan struct{})} // StopMachine hangs
	yaml := strings.Replace(baseYAML, "name: t", "name: t\nduration: 400ms", 1) +
		"events:\n" +
		"  - {at: 50%, kind: partition, for: 50ms}\n" +
		"  - {at: 20ms, kind: stop_machine, target: {name: east-1}}\n"
	s, list := newSched(t, yaml, d)
	ctx, cancel := context.WithCancel(context.Background())
	start := time.Now()
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()

	deadline := time.After(3 * time.Second)
	for {
		_, disconnected, _ := d.snapshot()
		if len(disconnected) > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("the partition at 50% of 400ms never happened: a hung StopMachine blocked the timeline")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if el := time.Since(start); el < 180*time.Millisecond {
		t.Errorf("the 50%% event fired after %v, want about 200ms", el)
	}
	cancel()
	<-done
	s.Wait() // the hung StopMachine ends with the context
	// The scheduler owns the list: read it only after Run has returned.
	if !list.Get("east-1").Stopped {
		t.Error("the stop at 20ms did not mark the machine")
	}
}

func TestRunEventsAtTheSameMomentAllRunInFileOrder(t *testing.T) {
	d := &fakeDocker{}
	yaml := eventYAML("  - {at: 20ms, kind: stop_machine, target: {name: east-1}}\n  - {at: 20ms, kind: stop_machine, target: {name: east-2}}\n")
	s, list := newSched(t, yaml, d)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	deadline := time.After(3 * time.Second)
	for {
		if stopped, _, _ := d.snapshot(); len(stopped) == 2 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("simultaneous events did not all run")
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	<-done
	s.Wait()
	for _, name := range []string{"east-1", "east-2"} {
		if !list.Get(name).Stopped {
			t.Errorf("%s is not marked stopped", name)
		}
	}
}

// Many norns answer at once while opportunities fire fast: every machine is
// offered and given exactly once. Run it under -race.
func TestRunNeverGivesOneMachineToTwoNorns(t *testing.T) {
	yaml := strings.Replace(baseYAML, "every: 1s-2s", "every: 1ms-2ms", 1)
	s, list := newSched(t, yaml, &fakeDocker{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()

	var mu sync.Mutex
	offered := map[string]int{}
	var wg sync.WaitGroup
	const norns = 12
	for id := uint64(1); id <= norns; id++ {
		n := newFakeNorn(id)
		s.Attach(ctx, n.handle())
		s.Ready(ctx, id, fmt.Sprintf("host-%d", id))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case o := <-n.offers:
					mu.Lock()
					offered[o.GetMachine()]++
					mu.Unlock()
					s.Confirm(ctx, n.id, o.GetOfferId())
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	free := 4 // east-1, east-2, west-2, west-3
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		got := len(offered)
		mu.Unlock()
		if got >= free {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("only %d of %d machines were offered", got, free)
		case <-time.After(5 * time.Millisecond):
		}
	}
	time.Sleep(100 * time.Millisecond) // time for any wrong second offer
	cancel()
	wg.Wait()
	<-done
	s.Wait()

	mu.Lock()
	defer mu.Unlock()
	for name, n := range offered {
		if n != 1 {
			t.Errorf("machine %s was offered %d times", name, n)
		}
		if name == "west-1" {
			t.Error("the first machine (already given to Primogenitor) was offered")
		}
	}
	for _, m := range list.All() {
		if !m.Given {
			t.Errorf("machine %s is not given at the end", m.Name)
		}
	}
}

func TestRunReturnsWhenContextIsCancelled(t *testing.T) {
	s, _ := newSched(t, baseYAML, &fakeDocker{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}
}

// The run does not end with `duration`: births continue after the timeline is over.
func TestRunKeepsOfferingAfterDurationEnds(t *testing.T) {
	yaml := strings.Replace(baseYAML, "name: t", "name: t\nduration: 60ms", 1)
	yaml = strings.Replace(yaml, "every: 1s-2s", "every: 40ms-40ms", 1) + "events:\n  - {at: 10ms, kind: partition, for: 20ms}\n"
	s, _ := newSched(t, yaml, &fakeDocker{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	defer func() { cancel(); <-done; s.Wait() }()

	n := newFakeNorn(1)
	s.Attach(ctx, n.handle())
	time.Sleep(200 * time.Millisecond) // well past duration (60ms)
	s.Ready(ctx, 1, "host-1")
	if o := n.next(t); o == nil || o.GetMachine() == "" {
		t.Fatal("no offer after duration ended")
	}
}
