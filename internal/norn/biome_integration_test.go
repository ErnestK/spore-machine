package norn

// Integration tests of the biome mode: the real scheduler, the real spawnrpc
// gRPC server, and the real norn code on one side of a real localhost stream;
// Docker and the node's spawn-control are replaced by fakes (and by the real
// spawncontrol where a test says so).

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sporemachine/internal/membership"
	"sporemachine/internal/spawncontrol"
	"sporemachine/internal/spawnproto"
	"sporemachine/internal/sporebiome/machines"
	"sporemachine/internal/sporebiome/scenario"
	"sporemachine/internal/sporebiome/scheduler"
	"sporemachine/internal/sporebiome/spawnrpc"
	"sporemachine/internal/sporepb"
)

type noDocker struct{}

func (noDocker) StopMachine(context.Context, string) error        { return nil }
func (noDocker) Connect(context.Context, string, string) error    { return nil }
func (noDocker) Disconnect(context.Context, string, string) error { return nil }

func biomeYAML(free int, every, timeout string) string {
	return fmt.Sprintf(`
name: it
seed: 9
spawning: {every: %s, decision_timeout: %s}
machines:
  - {group: east, zone: a1, count: %d, class: mid}
  - {group: west, zone: a2, count: 1, class: mid, first: true}
`, every, timeout, free)
}

type biomeRun struct {
	addr string
	list *machines.List
	stop func()
}

func serveBiomeOn(t *testing.T, lis net.Listener, yaml string) *biomeRun {
	t.Helper()
	sc, err := scenario.Parse(strings.NewReader(yaml))
	if err != nil {
		t.Fatal(err)
	}
	list := machines.New(sc.Specs())
	sched := scheduler.New(scheduler.Config{Scenario: sc, Machines: list, Docker: noDocker{}, NodePort: 7000, CommonNet: "c"})
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = spawnrpc.Serve(ctx, lis, sched) }()
	go func() { defer wg.Done(); sched.Run(ctx) }()
	b := &biomeRun{addr: lis.Addr().String(), list: list}
	b.stop = func() { cancel(); wg.Wait(); sched.Wait() }
	t.Cleanup(b.stop)
	return b
}

func startBiome(t *testing.T, yaml string) *biomeRun {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return serveBiomeOn(t, lis, yaml)
}

// recorder collects installs of all norns of one test.
type recorder struct {
	mu    sync.Mutex
	order []string // "tag machine" in install order
}

func (r *recorder) add(tag, machine string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.order = append(r.order, tag+" "+machine)
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.order)
}

func (r *recorder) machines() []string {
	var out []string
	for _, e := range r.all() {
		out = append(out, strings.Fields(e)[1])
	}
	return out
}

func (r *recorder) tags() []string {
	var out []string
	for _, e := range r.all() {
		out = append(out, strings.Fields(e)[0])
	}
	return out
}

type taggedInstaller struct {
	tag   string
	rec   *recorder
	fails func() bool // when set and true, the install fails
}

func (ti *taggedInstaller) InstallNode(_ context.Context, machine, _ string, _ []byte, _ []string) error {
	if ti.fails != nil && ti.fails() {
		return fmt.Errorf("install failed on %s", machine)
	}
	ti.rec.add(ti.tag, machine)
	return nil
}

type nornRig struct {
	n           *Norn
	sc          *spawnControl
	signals     chan spawnproto.SpawnSignal
	completions chan spawnproto.SpawnCompleted
}

// startNorn runs one norn in biome mode with a fake spawn-control.
func startNorn(t *testing.T, ctx context.Context, b *biomeRun, tag string, rec *recorder, agree bool, delay time.Duration) *nornRig {
	t.Helper()
	n, sc, _, completions := newBiomeNorn(t, ctx, agree, delay)
	n.genesis.SpawnRules.BiomeAddress = b.addr
	n.docker = &taggedInstaller{tag: tag, rec: rec}
	n.hostname = "machine-" + tag // norns of one test share a process, but not a machine
	rig := &nornRig{n: n, sc: sc, signals: signalsOf[n], completions: completions}
	go n.Run(ctx)
	return rig
}

func waitFor(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", within, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestBiomeFIFOOrderAcrossNorns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := startBiome(t, biomeYAML(6, "300ms-300ms", "5s"))
	rec := &recorder{}
	for _, tag := range []string{"A", "B", "C"} {
		startNorn(t, ctx, b, tag, rec, true, 0)
		time.Sleep(60 * time.Millisecond) // connect in a fixed order
	}
	waitFor(t, 5*time.Second, "six installs", func() bool { return len(rec.all()) >= 6 })
	if got := rec.tags()[:6]; !slices.Equal(got, []string{"A", "B", "C", "A", "B", "C"}) {
		t.Errorf("install order by norn = %v, want round robin A B C A B C: after an answer a norn goes to the end", got)
	}
}

func TestBiomePauseAndResumeChangeQueueMembership(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := startBiome(t, biomeYAML(4, "20ms-20ms", "5s"))
	rec := &recorder{}

	// The node already said "pause": the norn must not stand in the queue.
	n, sc, _, _ := newBiomeNorn(t, ctx, true, 0)
	n.genesis.SpawnRules.BiomeAddress = b.addr
	n.docker = &taggedInstaller{tag: "A", rec: rec}
	n.hostname = "machine-A"
	signals := signalsOf[n]
	signals <- spawnproto.SignalPause
	go n.Run(ctx)

	time.Sleep(400 * time.Millisecond)
	if got := rec.all(); len(got) != 0 || len(sc.candidates()) != 0 {
		t.Fatalf("a paused norn got offers: installs=%v proposals=%d", got, len(sc.candidates()))
	}
	signals <- spawnproto.SignalResume
	waitFor(t, 3*time.Second, "an install after resume", func() bool { return len(rec.all()) >= 1 })
}

// A refusal spends the opportunity: the next norn waits for the next one.
func TestBiomeRefusalSpendsTheOpportunity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := startBiome(t, biomeYAML(4, "300ms-300ms", "5s"))
	rec := &recorder{}
	a := startNorn(t, ctx, b, "A", rec, false, 0) // refuses
	time.Sleep(100 * time.Millisecond)
	bb := startNorn(t, ctx, b, "B", rec, true, 0)

	waitFor(t, 3*time.Second, "B's first proposal", func() bool { return len(bb.sc.candidates()) >= 1 })
	a.sc.mu.Lock()
	aAt := a.sc.seenAt[0]
	a.sc.mu.Unlock()
	bb.sc.mu.Lock()
	bAt := bb.sc.seenAt[0]
	bb.sc.mu.Unlock()
	if gap := bAt.Sub(aAt); gap < 250*time.Millisecond {
		t.Errorf("B was offered %v after A's refusal, want at least one opportunity (300ms) later", gap)
	}
}

// Many norns, few machines, fast opportunities: no machine is installed twice.
func TestBiomeNeverGivesOneMachineToTwoNorns(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := startBiome(t, biomeYAML(6, "5ms-10ms", "5s"))
	rec := &recorder{}
	for i := 0; i < 8; i++ {
		startNorn(t, ctx, b, fmt.Sprintf("n%d", i), rec, true, 0)
	}
	waitFor(t, 5*time.Second, "six installs", func() bool { return len(rec.all()) >= 6 })
	time.Sleep(300 * time.Millisecond) // time for a wrong seventh
	ms := rec.machines()
	if len(ms) != 6 {
		t.Fatalf("installs = %d (%v), want exactly 6 (one per free machine)", len(ms), ms)
	}
	seen := map[string]bool{}
	for _, m := range ms {
		if seen[m] {
			t.Errorf("machine %s was installed twice: %v", m, ms)
		}
		if m == "west-1" {
			t.Error("the first machine, taken by Primogenitor, was offered")
		}
		seen[m] = true
	}
}

// The node decides after the deadline: that norn installs nothing; the machine
// goes to a faster norn and exactly one install happens in total.
func TestBiomeLateNornNeverInstalls(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := startBiome(t, biomeYAML(1, "20ms-20ms", "300ms"))
	rec := &recorder{}
	startNorn(t, ctx, b, "slow", rec, true, 900*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	startNorn(t, ctx, b, "fast", rec, true, 0)

	waitFor(t, 5*time.Second, "an install", func() bool { return len(rec.all()) >= 1 })
	time.Sleep(1300 * time.Millisecond) // the slow node answers meanwhile
	got := rec.all()
	if len(got) != 1 || !strings.HasPrefix(got[0], "fast ") {
		t.Errorf("installs = %v, want exactly one, by the fast norn", got)
	}
}

func TestBiomeFailedInstallDoesNotBreakTheNornOrTheBiome(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := startBiome(t, biomeYAML(3, "20ms-20ms", "5s"))
	rec := &recorder{}
	var mu sync.Mutex
	failed := false
	n, _, _, completions := newBiomeNorn(t, ctx, true, 0)
	n.genesis.SpawnRules.BiomeAddress = b.addr
	n.docker = &taggedInstaller{tag: "A", rec: rec, fails: func() bool {
		mu.Lock()
		defer mu.Unlock()
		first := !failed
		failed = true
		return first
	}}
	go n.Run(ctx)

	waitFor(t, 5*time.Second, "an install after the failed one", func() bool { return len(rec.all()) >= 1 })
	select {
	case c := <-completions:
		if !strings.HasSuffix(c.Address, ":7000") {
			t.Errorf("SpawnCompleted address = %q", c.Address)
		}
	case <-time.After(time.Second):
		t.Fatal("no SpawnCompleted for the successful install")
	}
	if len(completions) != 0 {
		t.Error("a SpawnCompleted was sent for the failed install too")
	}
}

// The biome is not up yet: norn keeps trying and joins as soon as it is.
func TestNornReconnectsWhenTheBiomeComesUpLater(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	lis.Close() // nobody listens for now
	rec := &recorder{}
	n, _, _, _ := newBiomeNorn(t, ctx, true, 0)
	n.genesis.SpawnRules.BiomeAddress = addr
	n.docker = &taggedInstaller{tag: "A", rec: rec}
	go n.Run(ctx)

	time.Sleep(400 * time.Millisecond)
	lis2, err := net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("the port was taken meanwhile: %v", err)
	}
	serveBiomeOn(t, lis2, biomeYAML(2, "20ms-20ms", "5s"))
	waitFor(t, 8*time.Second, "an install after the biome came up", func() bool { return len(rec.all()) >= 1 })
}

// wireRealControl connects a norn to a real spawncontrol with a real membership.
func wireRealControl(ctx context.Context, n *Norn, mem *membership.Membership, genesis *sporepb.Genesis, generation int32) (proposalCount func() int) {
	proposals := make(chan spawnproto.SpawnProposal)
	completions := make(chan spawnproto.SpawnCompleted)
	signals := make(chan spawnproto.SpawnSignal, 1)
	ctl := spawncontrol.New(genesis, generation, mem, "self")
	go ctl.Run(ctx, proposals, completions, signals)

	counted := make(chan spawnproto.SpawnProposal)
	var mu sync.Mutex
	count := 0
	go func() {
		for {
			select {
			case p := <-counted:
				mu.Lock()
				count++
				mu.Unlock()
				select {
				case proposals <- p:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	n.proposals, n.completions, n.signals = counted, completions, signals
	return func() int { mu.Lock(); defer mu.Unlock(); return count }
}

// Real spawncontrol and real membership: the node keeps N living children,
// pauses at N, and tops up when one of them dies.
func TestBiomeTopUpToNWithRealSpawnControl(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for the spawn-control ticker (5s)")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := startBiome(t, biomeYAML(4, "20ms-20ms", "5s"))
	rec := &recorder{}
	genesis := testGenesis()
	genesis.SpawnRules.MaxChildrenPerNode = 2
	genesis.SpawnRules.BiomeAddress = b.addr
	mem := membership.New("self", nil)

	n, _, _, completions := newBiomeNorn(t, ctx, true, 0)
	n.genesis = genesis
	n.docker = &taggedInstaller{tag: "A", rec: rec}
	wireRealControl(ctx, n, mem, genesis, 0)
	_ = completions
	go n.Run(ctx)

	waitFor(t, 5*time.Second, "two installs", func() bool { return len(rec.all()) >= 2 })
	time.Sleep(500 * time.Millisecond)
	if got := len(rec.all()); got != 2 {
		t.Fatalf("installs = %d (%v), want exactly N=2 while both children live", got, rec.all())
	}

	// One child dies: a single death frees a slot and the node tops up.
	dead := rec.machines()[0] + ":7000"
	mem.HandlePing(&sporepb.PingRequest{FromAddress: "x", Piggyback: []*sporepb.MemberState{{Address: dead, Status: sporepb.MemberStatus_DEAD, Incarnation: 1}}})
	waitFor(t, 10*time.Second, "a replacement install", func() bool { return len(rec.all()) >= 3 })
	time.Sleep(500 * time.Millisecond)
	if got := len(rec.all()); got != 3 {
		t.Errorf("installs = %d, want exactly 3 (back to N=2 living)", got)
	}
}

// A node at the generation limit never agrees: it must not stand in the queue
// and eat opportunities, so no proposal ever reaches it.
func TestBiomeNodeAtDepthLimitNeverGetsOffers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := startBiome(t, biomeYAML(1, "30ms-30ms", "5s"))
	rec := &recorder{}

	deepGenesis := testGenesis()
	deepGenesis.SpawnRules.MaxGenerationDepth = 2
	deepGenesis.SpawnRules.BiomeAddress = b.addr
	deep, _, _, _ := newBiomeNorn(t, ctx, true, 0)
	deep.genesis = deepGenesis
	deep.docker = &taggedInstaller{tag: "deep", rec: rec}
	deep.hostname = "machine-deep"
	deepProposals := wireRealControl(ctx, deep, membership.New("self", nil), deepGenesis, 2)
	go deep.Run(ctx)

	time.Sleep(150 * time.Millisecond)
	okGenesis := testGenesis()
	okGenesis.SpawnRules.MaxGenerationDepth = 9
	okGenesis.SpawnRules.BiomeAddress = b.addr
	ok, _, _, _ := newBiomeNorn(t, ctx, true, 0)
	ok.genesis = okGenesis
	ok.docker = &taggedInstaller{tag: "ok", rec: rec}
	ok.hostname = "machine-ok"
	wireRealControl(ctx, ok, membership.New("self", nil), okGenesis, 0)
	go ok.Run(ctx)

	waitFor(t, 5*time.Second, "the install by the normal node", func() bool { return len(rec.all()) >= 1 })
	if got := rec.all(); len(got) != 1 || !strings.HasPrefix(got[0], "ok ") {
		t.Errorf("installs = %v, want one, by the node below the limit", got)
	}
	if n := deepProposals(); n != 0 {
		t.Errorf("the node at the depth limit got %d proposals, want 0", n)
	}
}
