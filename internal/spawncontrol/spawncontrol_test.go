package spawncontrol

import (
	"context"
	"testing"
	"time"

	"sporemachine/internal/membership"
	"sporemachine/internal/spawnproto"
	"sporemachine/internal/sporepb"
)

func newTestMembership(alive ...string) *membership.Membership {
	return membership.New("self", alive)
}

func TestDecideAgreesWithinDepthAndBatch(t *testing.T) {
	mem := newTestMembership("peer1", "peer2")
	c := &Controller{genesis: &sporepb.Genesis{}, ownGeneration: 0, mem: mem, selfAddress: "self"}

	got := c.decide()
	if !got.Agree {
		t.Fatalf("decide() = %+v, want Agree:true", got)
	}
	// SeedContacts must include this node's own address, not just its known
	// peers — otherwise the very first child spawned off a fresh node (whose
	// membership is still empty) has nothing to ping and can never join.
	if len(got.SeedContacts) != len(mem.AllAlivePeers())+1 {
		t.Fatalf("SeedContacts = %v, want all alive peers %v plus self", got.SeedContacts, mem.AllAlivePeers())
	}
	found := false
	for _, addr := range got.SeedContacts {
		if addr == "self" {
			found = true
		}
	}
	if !found {
		t.Fatalf("SeedContacts = %v, want to include own address %q", got.SeedContacts, "self")
	}
}

func TestDecideSeedContactsIncludesSelfEvenWithNoKnownPeers(t *testing.T) {
	mem := newTestMembership() // fresh node, no known peers yet
	c := &Controller{genesis: &sporepb.Genesis{}, mem: mem, selfAddress: "self"}

	got := c.decide()
	if !got.Agree {
		t.Fatalf("decide() = %+v, want Agree:true", got)
	}
	if len(got.SeedContacts) != 1 || got.SeedContacts[0] != "self" {
		t.Fatalf("SeedContacts = %v, want exactly [\"self\"] (the child must have someone to ping)", got.SeedContacts)
	}
}

func TestDecideRejectsBeyondMaxGenerationDepth(t *testing.T) {
	genesis := &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{MaxGenerationDepth: 2}}
	mem := newTestMembership()
	c := &Controller{genesis: genesis, ownGeneration: 2, mem: mem} // candidate generation = 3 > 2

	got := c.decide()
	if got.Agree {
		t.Fatalf("decide() = %+v, want Agree:false (candidate generation exceeds max depth)", got)
	}
}

func TestDecideMaxGenerationDepthZeroMeansUnlimited(t *testing.T) {
	genesis := &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{MaxGenerationDepth: 0}}
	mem := newTestMembership()
	c := &Controller{genesis: genesis, ownGeneration: 50, mem: mem}

	got := c.decide()
	if !got.Agree {
		t.Fatalf("decide() = %+v, want Agree:true (max_generation_depth==0 means no limit)", got)
	}
}

func TestDecideRefusesWhenAllChildrenAlive(t *testing.T) {
	mem := newTestMembership("c1", "c2", "c3", "c4", "c5")
	c := &Controller{
		genesis:  &sporepb.Genesis{},
		mem:      mem,
		children: []string{"c1", "c2", "c3", "c4", "c5"},
	}

	got := c.decide()
	if got.Agree {
		t.Fatalf("decide() = %+v, want Agree:false (N living children already)", got)
	}
}

// A dead child frees its slot at once: the node tops up to N, there is no
// pause by time any more.
func TestDecideDeadChildFreesSlot(t *testing.T) {
	mem := newTestMembership("c3") // only c3 of the five children is alive
	c := &Controller{
		genesis:  &sporepb.Genesis{},
		mem:      mem,
		children: []string{"c1", "c2", "c3", "c4", "c5"},
	}

	got := c.decide()
	if !got.Agree {
		t.Fatalf("decide() = %+v, want Agree:true (only 1 of 5 children alive)", got)
	}
}

func TestMaxChildrenDefaultsAndOverride(t *testing.T) {
	tests := []struct {
		name string
		rule int32
		want int
	}{
		{"unset falls back to default", 0, defaultMaxChildren},
		{"genesis value used when set", 7, 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &Controller{genesis: &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{MaxChildrenPerNode: tt.rule}}}
			if got := c.maxChildren(); got != tt.want {
				t.Errorf("maxChildren() = %d, want %d", got, tt.want)
			}
		})
	}
}

// TestRunSignalsPauseAtN drives the real channel-based Run loop: no signal
// below N living children, SignalPause the moment the count reaches N.
func TestRunSignalsPauseAtN(t *testing.T) {
	genesis := &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{MaxChildrenPerNode: 2}}
	mem := newTestMembership()
	c := New(genesis, 0, mem, "self")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proposals := make(chan spawnproto.SpawnProposal)
	completions := make(chan spawnproto.SpawnCompleted)
	signals := make(chan spawnproto.SpawnSignal, 1)
	go c.Run(ctx, proposals, completions, signals)

	send := func(addr string) {
		select {
		case completions <- spawnproto.SpawnCompleted{Address: addr}:
		case <-time.After(time.Second):
			t.Fatal("timed out sending SpawnCompleted")
		}
	}

	send("c1") // 1 of 2: still room, no signal expected
	select {
	case sig := <-signals:
		t.Fatalf("got signal %v after 1/2 children, want none", sig)
	case <-time.After(100 * time.Millisecond):
	}

	send("c2") // 2 of 2: pause
	select {
	case sig := <-signals:
		if sig != spawnproto.SignalPause {
			t.Fatalf("signal = %v, want SignalPause", sig)
		}
	case <-time.After(time.Second):
		t.Fatal("no SignalPause after reaching N living children")
	}
}

// markDead makes mem see addr as DEAD through the public ping path, the way
// SWIM gossip would (a higher incarnation wins).
func markDead(mem *membership.Membership, addr string) {
	mem.HandlePing(&sporepb.PingRequest{
		FromAddress: "someone",
		Piggyback:   []*sporepb.MemberState{{Address: addr, Status: sporepb.MemberStatus_DEAD, Incarnation: 1}},
	})
}

func recvSignal(t *testing.T, ch chan spawnproto.SpawnSignal, within time.Duration) (spawnproto.SpawnSignal, bool) {
	t.Helper()
	select {
	case s := <-ch:
		return s, true
	case <-time.After(within):
		return 0, false
	}
}

func TestSeedContactsStartWithOwnAddress(t *testing.T) {
	c := &Controller{genesis: &sporepb.Genesis{}, mem: newTestMembership("p1", "p2"), selfAddress: "self"}
	got := c.decide()
	if len(got.SeedContacts) == 0 || got.SeedContacts[0] != "self" {
		t.Fatalf("SeedContacts = %v, want the node's own address first", got.SeedContacts)
	}
}

// A child just installed is unknown to SWIM, yet it must count as living, or
// the node would spawn more than N children before SWIM catches up.
func TestFreshChildCountsAsAliveBeforeSwimKnowsIt(t *testing.T) {
	genesis := &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{MaxChildrenPerNode: 1}}
	c := New(genesis, 0, newTestMembership(), "self")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proposals := make(chan spawnproto.SpawnProposal)
	completions := make(chan spawnproto.SpawnCompleted)
	signals := make(chan spawnproto.SpawnSignal, 1)
	go c.Run(ctx, proposals, completions, signals)

	completions <- spawnproto.SpawnCompleted{Address: "new-child:7000"}
	if sig, ok := recvSignal(t, signals, time.Second); !ok || sig != spawnproto.SignalPause {
		t.Fatalf("signal = %v (got=%v), want SignalPause: the fresh child must count", sig, ok)
	}
	reply := make(chan spawnproto.SpawnDecision, 1)
	proposals <- spawnproto.SpawnProposal{Reply: reply}
	if d := <-reply; d.Agree {
		t.Errorf("decision = %+v, want Agree:false with N living children", d)
	}
}

func TestUpdateSignalSendsOnlyOnChange(t *testing.T) {
	genesis := &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{MaxChildrenPerNode: 2}}
	mem := newTestMembership("c1", "c2")
	c := &Controller{genesis: genesis, mem: mem, children: []string{"c1", "c2"}}
	signals := make(chan spawnproto.SpawnSignal, 1)

	c.updateSignal(signals)
	if sig, ok := recvSignal(t, signals, 50*time.Millisecond); !ok || sig != spawnproto.SignalPause {
		t.Fatalf("first update: signal = %v got=%v, want SignalPause", sig, ok)
	}
	c.updateSignal(signals)
	if sig, ok := recvSignal(t, signals, 50*time.Millisecond); ok {
		t.Fatalf("repeated update sent %v again, want no signal while the state is unchanged", sig)
	}

	markDead(mem, "c1") // a single death frees a slot
	c.updateSignal(signals)
	if sig, ok := recvSignal(t, signals, 50*time.Millisecond); !ok || sig != spawnproto.SignalResume {
		t.Fatalf("after one death: signal = %v got=%v, want SignalResume", sig, ok)
	}
	c.updateSignal(signals)
	if sig, ok := recvSignal(t, signals, 50*time.Millisecond); ok {
		t.Fatalf("repeated update sent %v again", sig)
	}
}

// The ticker notices a death although norn is paused and sends no proposals.
func TestTickerNoticesDeathWhilePaused(t *testing.T) {
	genesis := &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{MaxChildrenPerNode: 2}}
	mem := newTestMembership()
	c := New(genesis, 0, mem, "self")
	c.checkInterval = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan spawnproto.SpawnSignal, 1)
	completions := make(chan spawnproto.SpawnCompleted)
	go c.Run(ctx, make(chan spawnproto.SpawnProposal), completions, signals)

	completions <- spawnproto.SpawnCompleted{Address: "c1"}
	completions <- spawnproto.SpawnCompleted{Address: "c2"}
	if sig, ok := recvSignal(t, signals, time.Second); !ok || sig != spawnproto.SignalPause {
		t.Fatalf("signal = %v got=%v, want SignalPause at N children", sig, ok)
	}
	markDead(mem, "c2")
	if sig, ok := recvSignal(t, signals, time.Second); !ok || sig != spawnproto.SignalResume {
		t.Fatalf("signal = %v got=%v, want SignalResume after a death noticed by the ticker", sig, ok)
	}
}

func TestDepthLimitPausesFromTheStart(t *testing.T) {
	genesis := &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{MaxGenerationDepth: 2}}
	c := New(genesis, 2, newTestMembership(), "self") // a child would be generation 3
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan spawnproto.SpawnSignal, 1)
	go c.Run(ctx, make(chan spawnproto.SpawnProposal), make(chan spawnproto.SpawnCompleted), signals)
	if sig, ok := recvSignal(t, signals, time.Second); !ok || sig != spawnproto.SignalPause {
		t.Fatalf("signal = %v got=%v, want an immediate SignalPause at the depth limit", sig, ok)
	}
}

func TestNoDepthLimitMeansNoPause(t *testing.T) {
	c := New(&sporepb.Genesis{}, 40, newTestMembership(), "self")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan spawnproto.SpawnSignal, 1)
	go c.Run(ctx, make(chan spawnproto.SpawnProposal), make(chan spawnproto.SpawnCompleted), signals)
	if sig, ok := recvSignal(t, signals, 100*time.Millisecond); ok {
		t.Fatalf("got %v with no depth limit and no children", sig)
	}
}

func TestSendLatestNeverBlocksAndKeepsTheLatest(t *testing.T) {
	ch := make(chan spawnproto.SpawnSignal, 1)
	done := make(chan struct{})
	go func() {
		sendLatest(ch, spawnproto.SignalPause)
		sendLatest(ch, spawnproto.SignalResume) // the first one was not taken
		sendLatest(ch, spawnproto.SignalPause)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("sendLatest blocked on a full channel")
	}
	if got := <-ch; got != spawnproto.SignalPause {
		t.Errorf("kept signal = %v, want the latest (SignalPause)", got)
	}
	if len(ch) != 0 {
		t.Errorf("channel holds %d signals, want 1 in total", len(ch)+1)
	}
}
