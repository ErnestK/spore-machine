package norn

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"sporemachine/internal/dockerctl"
	"sporemachine/internal/spawnproto"
	"sporemachine/internal/sporepb"
)

// fakeStream records what the norn sends; Recv blocks (not used by these tests).
type fakeStream struct {
	grpc.ClientStream
	mu      sync.Mutex
	sent    []*sporepb.NornMessage
	sendErr error
}

func (f *fakeStream) Send(m *sporepb.NornMessage) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sendErr != nil {
		return f.sendErr
	}
	f.sent = append(f.sent, m)
	return nil
}

func (f *fakeStream) Recv() (*sporepb.BiomeMessage, error) { select {} }

// kinds lists the sent messages as short names, in order.
func (f *fakeStream) kinds() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, m := range f.sent {
		switch b := m.GetBody().(type) {
		case *sporepb.NornMessage_Ready:
			out = append(out, "ready")
		case *sporepb.NornMessage_Pause:
			out = append(out, "pause")
		case *sporepb.NornMessage_Confirm:
			out = append(out, "confirm")
		case *sporepb.NornMessage_Decline:
			out = append(out, "decline:"+b.Decline.GetReason())
		}
	}
	return out
}

func (f *fakeStream) first(kind string) *sporepb.NornMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.sent {
		switch m.GetBody().(type) {
		case *sporepb.NornMessage_Confirm:
			if kind == "confirm" {
				return m
			}
		}
	}
	return nil
}

type installCall struct {
	machine, dir string
	binary       []byte
	args         []string
	hasDeadline  bool
	extra        []dockerctl.File
}

type fakeInstaller struct {
	mu    sync.Mutex
	calls []installCall
	err   error
	hook  func() // runs inside the install, e.g. to simulate a signal
}

func (f *fakeInstaller) InstallNode(ctx context.Context, machine, dir string, binary []byte, extra []dockerctl.File, args []string) error {
	_, has := ctx.Deadline()
	f.mu.Lock()
	f.calls = append(f.calls, installCall{machine, dir, binary, slices.Clone(args), has, slices.Clone(extra)})
	err, hook := f.err, f.hook
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return err
}

func (f *fakeInstaller) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// spawnControl answers norn's proposals like node-spawn-control would.
type spawnControl struct {
	mu        sync.Mutex
	seen      []string // candidate ids, in order of arrival
	seenAt    []time.Time
	agree     bool
	delay     time.Duration
	proposals chan spawnproto.SpawnProposal
}

func newSpawnControl(ctx context.Context, agree bool, delay time.Duration) *spawnControl {
	sc := &spawnControl{agree: agree, delay: delay, proposals: make(chan spawnproto.SpawnProposal)}
	go func() {
		for {
			select {
			case p := <-sc.proposals:
				sc.mu.Lock()
				sc.seen = append(sc.seen, p.CandidateID)
				sc.seenAt = append(sc.seenAt, time.Now())
				sc.mu.Unlock()
				go func() {
					time.Sleep(sc.delay)
					p.Reply <- spawnproto.SpawnDecision{Agree: sc.agree}
				}()
			case <-ctx.Done():
				return
			}
		}
	}()
	return sc
}

func (s *spawnControl) candidates() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.seen)
}

// signalsOf maps a norn built by newBiomeNorn to the send side of its signals channel.
var signalsOf = map[*Norn]chan spawnproto.SpawnSignal{}

func testGenesis() *sporepb.Genesis {
	return &sporepb.Genesis{NetworkId: "net-1", OwnerPublicKey: []byte("owner-public-key"), SpawnRules: &sporepb.SpawnRules{SpawnMode: sporepb.SpawnMode_DOCKER}}
}

func newBiomeNorn(t *testing.T, ctx context.Context, agree bool, delay time.Duration) (*Norn, *spawnControl, *fakeInstaller, chan spawnproto.SpawnCompleted) {
	t.Helper()
	sc := newSpawnControl(ctx, agree, delay)
	completions := make(chan spawnproto.SpawnCompleted, 8)
	binary := filepath.Join(t.TempDir(), "node")
	if err := os.WriteFile(binary, []byte("node-binary-bytes"), 0o755); err != nil {
		t.Fatal(err)
	}
	inst := &fakeInstaller{}
	n := &Norn{
		genesis: testGenesis(), ownIdentity: "parent-id", graph: newFakeGraph(),
		proposals: sc.proposals, completions: completions,
		nodeBinary: binary, docker: inst,
	}
	sig := make(chan spawnproto.SpawnSignal, 1)
	n.signals = sig
	signalsOf[n] = sig
	return n, sc, inst, completions
}

func offerOf(id, machine string, timeout time.Duration) *sporepb.Offer {
	return &sporepb.Offer{OfferId: id, Machine: machine, Address: machine + ":7000", DecisionTimeoutMs: timeout.Milliseconds()}
}

func newSession(paused bool) (*session, *fakeStream, *bool) {
	st := &fakeStream{}
	p := paused
	return &session{stream: st, hostname: "host-1", paused: &p}, st, &p
}

func TestHandleOfferAgreeConfirmsInstallsAndCompletes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, sc, inst, completions := newBiomeNorn(t, ctx, true, 0)
	ses, st, _ := newSession(false)

	if err := n.handleOffer(ctx, ses, offerOf("o-7", "east-4", 5*time.Second), time.Now()); err != nil {
		t.Fatalf("handleOffer() error: %v", err)
	}
	// Confirm, then Pause while installing, then Ready when done.
	if got := st.kinds(); !slices.Equal(got, []string{"confirm", "pause", "ready"}) {
		t.Fatalf("messages = %v, want [confirm pause ready]", got)
	}
	confirm := st.first("confirm").GetConfirm()
	if confirm.GetOfferId() != "o-7" {
		t.Errorf("Confirm.offer_id = %q", confirm.GetOfferId())
	}
	if inst.count() != 1 {
		t.Fatalf("installs = %d, want 1", inst.count())
	}
	call := inst.calls[0]
	uuid := confirm.GetNodeUuid()
	if call.machine != "east-4" || call.dir != "/opt/spore/"+uuid {
		t.Errorf("install into %s %s, want east-4 /opt/spore/%s", call.machine, call.dir, uuid)
	}
	// One UUID through the whole chain: proposal, Confirm, install dir, SpawnCompleted.
	if seen := sc.candidates(); len(seen) != 1 || seen[0] != uuid {
		t.Errorf("proposal candidates %v, Confirm uuid %q: must be the same", seen, uuid)
	}
	select {
	case c := <-completions:
		if c.CandidateID != uuid || c.Address != "east-4:7000" {
			t.Errorf("SpawnCompleted = %+v, want %s east-4:7000", c, uuid)
		}
	case <-time.After(time.Second):
		t.Fatal("no SpawnCompleted after a successful install")
	}
	if !call.hasDeadline {
		t.Error("the install ran without a time limit")
	}
}

func TestHandleOfferNodeDeclines(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, completions := newBiomeNorn(t, ctx, false, 0)
	ses, st, _ := newSession(false)
	if err := n.handleOffer(ctx, ses, offerOf("o-1", "east-1", 5*time.Second), time.Now()); err != nil {
		t.Fatal(err)
	}
	if got := st.kinds(); !slices.Equal(got, []string{"decline:node declined"}) {
		t.Errorf("messages = %v, want one Decline", got)
	}
	if inst.count() != 0 || len(completions) != 0 {
		t.Errorf("installs=%d completions=%d, want none after a refusal", inst.count(), len(completions))
	}
}

// The node answers after the offer's deadline: nothing is installed and no
// Confirm is sent, so the machine can go to someone else safely.
func TestHandleOfferTooLateInstallsNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, completions := newBiomeNorn(t, ctx, true, 400*time.Millisecond)
	ses, st, _ := newSession(false)
	start := time.Now()
	if err := n.handleOffer(ctx, ses, offerOf("o-1", "east-1", 200*time.Millisecond), start); err != nil {
		t.Fatal(err)
	}
	if got := st.kinds(); !slices.Equal(got, []string{"decline:expired"}) {
		t.Errorf("messages = %v, want one Decline with reason expired", got)
	}
	if el := time.Since(start); el > 300*time.Millisecond {
		t.Errorf("gave up after %v, want near the deadline (180ms)", el)
	}
	time.Sleep(450 * time.Millisecond) // the late answer arrives into an abandoned channel
	if inst.count() != 0 || len(completions) != 0 {
		t.Errorf("late node answer caused installs=%d completions=%d", inst.count(), len(completions))
	}
	if kinds := st.kinds(); len(kinds) != 1 {
		t.Errorf("messages after the late answer = %v", kinds)
	}
}

// The deadline counts from the moment the offer arrived on the stream, even
// if norn got round to it much later (it was busy installing).
func TestHandleOfferDeadlineCountsFromArrival(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, _ := newBiomeNorn(t, ctx, true, 0) // the node answers at once
	ses, st, _ := newSession(false)
	arrived := time.Now().Add(-1900 * time.Millisecond)
	if err := n.handleOffer(ctx, ses, offerOf("o-1", "east-1", 2*time.Second), arrived); err != nil {
		t.Fatal(err)
	}
	if got := st.kinds(); !slices.Equal(got, []string{"decline:expired"}) {
		t.Errorf("messages = %v, want expired: 1.9s of a 2s window (minus 10%%) were spent waiting", got)
	}
	if inst.count() != 0 {
		t.Errorf("installs = %d, want 0", inst.count())
	}
}

func TestHandleOfferInstallFailureIsOnlyLogged(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, completions := newBiomeNorn(t, ctx, true, 0)
	inst.err = errors.New("docker exploded")
	ses, st, _ := newSession(false)
	if err := n.handleOffer(ctx, ses, offerOf("o-1", "east-1", 5*time.Second), time.Now()); err != nil {
		t.Fatalf("handleOffer() = %v, an install failure must not break the stream", err)
	}
	if got := st.kinds(); !slices.Equal(got, []string{"confirm", "pause", "ready"}) {
		t.Errorf("messages = %v: the norn must come back with Ready even after a failed install", got)
	}
	if len(completions) != 0 {
		t.Error("SpawnCompleted was sent for a failed install")
	}
}

func TestHandleOfferStaysOutOfQueueIfNodeSaidPauseDuringInstall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, _ := newBiomeNorn(t, ctx, true, 0)
	ses, st, paused := newSession(false)
	inst.hook = func() { *paused = true } // the node's active list filled up meanwhile
	if err := n.handleOffer(ctx, ses, offerOf("o-1", "east-1", 5*time.Second), time.Now()); err != nil {
		t.Fatal(err)
	}
	if got := st.kinds(); !slices.Equal(got, []string{"confirm", "pause"}) {
		t.Errorf("messages = %v, want no Ready while paused", got)
	}
}

func TestHandleOfferSendErrorOnConfirmInstallsNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, _ := newBiomeNorn(t, ctx, true, 0)
	ses, st, _ := newSession(false)
	st.sendErr = errors.New("stream closed")
	if err := n.handleOffer(ctx, ses, offerOf("o-1", "east-1", 5*time.Second), time.Now()); err == nil {
		t.Error("handleOffer() = nil, want the stream error")
	}
	if inst.count() != 0 {
		t.Errorf("installs = %d, want 0 when Confirm could not be sent", inst.count())
	}
}

func TestHandleOfferContextCancelledSendsNothing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	n, _, inst, _ := newBiomeNorn(t, context.Background(), true, time.Hour)
	ses, st, _ := newSession(false)
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	if err := n.handleOffer(ctx, ses, offerOf("o-1", "east-1", time.Hour), time.Now()); err != nil {
		t.Fatal(err)
	}
	if len(st.kinds()) != 0 || inst.count() != 0 {
		t.Errorf("messages=%v installs=%d, want nothing", st.kinds(), inst.count())
	}
}

func TestHandleOfferWithoutDeadlineUsesDefault(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, _ := newBiomeNorn(t, ctx, true, 0)
	ses, _, _ := newSession(false)
	o := &sporepb.Offer{OfferId: "o-1", Machine: "east-1", Address: "east-1:7000"} // no decision_timeout_ms
	if err := n.handleOffer(ctx, ses, o, time.Now()); err != nil {
		t.Fatal(err)
	}
	if inst.count() != 1 {
		t.Errorf("installs = %d, want 1: a missing timeout means the default, not 'expired'", inst.count())
	}
}

func TestApplySignalSendsPauseAndReady(t *testing.T) {
	ses, st, paused := newSession(false)
	if err := ses.applySignal(spawnproto.SignalPause); err != nil || !*paused {
		t.Fatalf("pause: err=%v paused=%v", err, *paused)
	}
	if err := ses.applySignal(spawnproto.SignalResume); err != nil || *paused {
		t.Fatalf("resume: err=%v paused=%v", err, *paused)
	}
	if got := st.kinds(); !slices.Equal(got, []string{"pause", "ready"}) {
		t.Errorf("messages = %v", got)
	}
	if err := ses.applySignal(spawnproto.SpawnSignal(99)); err != nil {
		t.Errorf("an unknown signal returned %v", err)
	}
}

func TestInstallOnMachineArguments(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, _ := newBiomeNorn(t, ctx, true, 0)

	files, err := n.childFiles("child-uuid", "east-4:7000")
	if err != nil {
		t.Fatal(err)
	}
	if got := n.graph.(*fakeGraph).birthCount(); got != 1 {
		t.Fatalf("birth leaves = %d, want 1 (the parent records the child's birth leaf)", got)
	}
	err = n.installOnMachine(ctx, "east-4", "east-4:7000", "child-uuid", files)
	if err != nil {
		t.Fatalf("installOnMachine() error: %v", err)
	}
	if inst.count() != 1 {
		t.Fatalf("installs = %d", inst.count())
	}
	c := inst.calls[0]
	if c.machine != "east-4" || c.dir != "/opt/spore/child-uuid" {
		t.Errorf("machine/dir = %s %s", c.machine, c.dir)
	}
	if !bytes.Equal(c.binary, []byte("node-binary-bytes")) {
		t.Errorf("installed binary = %q, want the norn's own binary", c.binary)
	}
	want := map[string]string{
		"--identity": "child-uuid", "--parent-id": "parent-id", "--host": "0.0.0.0", "--port": "7000",
		"--advertise-address": "east-4:7000",
	}
	got := map[string]string{}
	for _, a := range c.args {
		k, v, _ := strings.Cut(a, "=")
		got[k] = v
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	// Genesis goes to the child unchanged.
	raw, err := base64.StdEncoding.DecodeString(got["--genesis-b64"])
	if err != nil {
		t.Fatal(err)
	}
	var g sporepb.Genesis
	if err := proto.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(&g, n.genesis) {
		t.Errorf("child Genesis differs from the parent's: %v vs %v", &g, n.genesis)
	}
	// The node binary defines no such flags; passing them would make it exit.
	if _, ok := got["--seed-contacts"]; ok {
		t.Error("--seed-contacts is still passed")
	}
	if _, ok := got["--generation"]; ok {
		t.Error("--generation is still passed")
	}
	// The key and the parent's leaf go as files in the same tar.
	names := map[string]int64{}
	for _, f := range c.extra {
		names[f.Name] = f.Mode
	}
	if names["node.key"] != 0o600 {
		t.Errorf("node.key mode = %o, want 0600 (files: %v)", names["node.key"], names)
	}
	if _, ok := names["parent_leaf.pb"]; !ok {
		t.Errorf("parent_leaf.pb missing (files: %v)", names)
	}
	// Nothing secret travels in the flags: only the owner's PUBLIC key is in Genesis.
	if all := strings.Join(c.args, " "); strings.Contains(all, "PRIVATE") || strings.Contains(strings.ToLower(all), "private") {
		t.Errorf("flags mention a private key: %s", all)
	}
}

func TestInstallOnMachineErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n, _, inst, _ := newBiomeNorn(t, ctx, true, 0)

	if err := n.installOnMachine(ctx, "m", "no-port-here", "u", nil); err == nil {
		t.Error("a child address without a port was accepted")
	}
	n.nodeBinary = filepath.Join(t.TempDir(), "missing")
	if err := n.installOnMachine(ctx, "m", "m:7000", "u", nil); err == nil {
		t.Error("a missing node binary was accepted")
	}
	if inst.count() != 0 {
		t.Errorf("installs = %d, want none on errors", inst.count())
	}
	n2, _, inst2, _ := newBiomeNorn(t, ctx, true, 0)
	inst2.err = errors.New("no such container")
	if err := n2.installOnMachine(ctx, "m", "m:7000", "u", nil); err == nil {
		t.Error("an installer error was swallowed")
	}
}

func TestAskNodeAnswersDeadlineAndCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	n, _, _, _ := newBiomeNorn(t, ctx, true, 0)
	if d, ok := n.askNode(ctx, "c1", time.Time{}); !ok || !d.Agree {
		t.Errorf("no deadline: got %+v ok=%v, want the node's Agree", d, ok)
	}
	if d, ok := n.askNode(ctx, "c2", time.Now().Add(time.Second)); !ok || !d.Agree {
		t.Errorf("answer before the deadline: got %+v ok=%v", d, ok)
	}

	// Nobody reads proposals: the deadline ends the wait.
	stuck := &Norn{proposals: make(chan spawnproto.SpawnProposal)}
	start := time.Now()
	if _, ok := stuck.askNode(ctx, "c3", time.Now().Add(50*time.Millisecond)); ok {
		t.Error("askNode reported an answer from a node that never read the proposal")
	}
	if time.Since(start) > time.Second {
		t.Error("askNode did not stop at the deadline")
	}

	cctx, ccancel := context.WithCancel(context.Background())
	go func() { time.Sleep(30 * time.Millisecond); ccancel() }()
	if _, ok := stuck.askNode(cctx, "c4", time.Time{}); ok {
		t.Error("askNode reported an answer after the context was cancelled")
	}
}

// Without a biome the timer mode skips proposals while the node says "pause".
func TestRunTimerSkipsProposalsWhilePaused(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sc := newSpawnControl(ctx, false, 0) // refuses, so norn never spawns a process
	signals := make(chan spawnproto.SpawnSignal, 1)
	n := &Norn{
		genesis:   &sporepb.Genesis{SpawnRules: &sporepb.SpawnRules{SpawnIntervalSeconds: 1}},
		proposals: sc.proposals, completions: make(chan spawnproto.SpawnCompleted, 1), signals: signals,
	}
	go n.Run(ctx)

	signals <- spawnproto.SignalPause
	time.Sleep(2300 * time.Millisecond) // two ticks pass
	if got := len(sc.candidates()); got != 0 {
		t.Fatalf("%d proposals while paused, want 0", got)
	}
	signals <- spawnproto.SignalResume
	time.Sleep(1300 * time.Millisecond)
	if got := len(sc.candidates()); got < 1 {
		t.Fatalf("no proposal after resume, got %d", got)
	}
}

func TestSpawnRefusesDockerModeWithoutAMachine(t *testing.T) {
	n := &Norn{genesis: testGenesis(), nodeBinary: "/bin/true"}
	if _, err := n.spawn("c"); err == nil {
		t.Fatal("spawn() with SpawnMode DOCKER and no machine returned nil error")
	}
}
