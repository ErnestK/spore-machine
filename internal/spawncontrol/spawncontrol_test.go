package spawncontrol

import (
	"context"
	"sync"
	"testing"
	"time"

	"sporemachine/internal/spawnproto"
)

// fakeSlots stands in for activelist.
type fakeSlots struct {
	mu       sync.Mutex
	size     int
	used     int
	children []string
}

func (f *fakeSlots) HasFreeSlot() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.used < f.size
}

func (f *fakeSlots) AddChild(_ context.Context, id, _ string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.used++
	f.children = append(f.children, id)
}

func (f *fakeSlots) set(used int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.used = used
}

func ask(t *testing.T, proposals chan spawnproto.SpawnProposal) spawnproto.SpawnDecision {
	t.Helper()
	reply := make(chan spawnproto.SpawnDecision, 1)
	proposals <- spawnproto.SpawnProposal{CandidateID: "c", Reply: reply}
	select {
	case d := <-reply:
		return d
	case <-time.After(time.Second):
		t.Fatal("no decision")
		return spawnproto.SpawnDecision{}
	}
}

func waitSignal(t *testing.T, signals chan spawnproto.SpawnSignal, want spawnproto.SpawnSignal) {
	t.Helper()
	select {
	case got := <-signals:
		if got != want {
			t.Fatalf("signal = %v, want %v", got, want)
		}
	case <-time.After(time.Second):
		t.Fatalf("no signal, want %v", want)
	}
}

func start(t *testing.T, sl *fakeSlots) (chan spawnproto.SpawnProposal, chan spawnproto.SpawnCompleted, chan spawnproto.SpawnSignal) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := New(sl)
	c.checkInterval = 20 * time.Millisecond
	proposals := make(chan spawnproto.SpawnProposal)
	completions := make(chan spawnproto.SpawnCompleted)
	signals := make(chan spawnproto.SpawnSignal, 1)
	go c.Run(ctx, proposals, completions, signals)
	return proposals, completions, signals
}

// Agree while the active list has a free slot, refuse when full.
func TestDecideBySlot(t *testing.T) {
	sl := &fakeSlots{size: 2}
	proposals, _, _ := start(t, sl)
	if !ask(t, proposals).Agree {
		t.Fatal("refused with free slots")
	}
	sl.set(2)
	if ask(t, proposals).Agree {
		t.Fatal("agreed with a full list")
	}
}

// SpawnCompleted adds the child to the active list; a full list pauses norn.
func TestCompletionAddsChildAndPausesWhenFull(t *testing.T) {
	sl := &fakeSlots{size: 1}
	_, completions, signals := start(t, sl)
	completions <- spawnproto.SpawnCompleted{CandidateID: "child-1", Address: "m:7000"}
	waitSignal(t, signals, spawnproto.SignalPause)
	sl.mu.Lock()
	defer sl.mu.Unlock()
	if len(sl.children) != 1 || sl.children[0] != "child-1" {
		t.Fatalf("children = %v, want [child-1]", sl.children)
	}
}

// A slot freed by ping is noticed by the ticker while norn is paused.
func TestTickerResumesWhenSlotFrees(t *testing.T) {
	sl := &fakeSlots{size: 1, used: 1}
	_, _, signals := start(t, sl)
	waitSignal(t, signals, spawnproto.SignalPause) // full from the start
	sl.set(0)
	waitSignal(t, signals, spawnproto.SignalResume)
}

// Signals are sent only on a change of state.
func TestUpdateSignalSendsOnlyOnChange(t *testing.T) {
	sl := &fakeSlots{size: 1, used: 1}
	c := New(sl)
	signals := make(chan spawnproto.SpawnSignal, 1)
	c.updateSignal(signals)
	<-signals
	c.updateSignal(signals)
	if len(signals) != 0 {
		t.Fatal("a second pause was sent without a change")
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
