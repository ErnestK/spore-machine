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
)

type collectCall struct {
	label string
	nodes []string
}

type fakeCollector struct {
	mu    sync.Mutex
	calls []collectCall
	err   error
}

func (c *fakeCollector) Collect(_ context.Context, label string, nodes []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, collectCall{label, slices.Clone(nodes)})
	return c.err
}

func (c *fakeCollector) snapshot() []collectCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.calls)
}

func TestCollectNodesOnlyGivenAndNotStopped(t *testing.T) {
	s, list := newSched(t, baseYAML, &fakeDocker{})
	list.Get("east-1").Given = true
	list.Get("east-2").Given = true
	list.Get("east-2").Stopped = true
	list.Get("west-2").Reserved = true // offered, not confirmed
	got := s.CollectNodes()
	slices.Sort(got)
	if want := []string{"east-1", "west-1"}; !slices.Equal(got, want) {
		t.Errorf("CollectNodes() = %v, want %v (west-1 is the first machine)", got, want)
	}
}

func TestCollectNodesOrderDeterministicBySeed(t *testing.T) {
	order := func(seed int) []string {
		s, list := newSched(t, strings.Replace(baseYAML, "seed: 5", fmt.Sprintf("seed: %d", seed), 1), &fakeDocker{})
		for _, m := range list.All() {
			m.Given = true
		}
		return s.CollectNodes()
	}
	a := order(7)
	if !slices.Equal(a, order(7)) {
		t.Error("same seed, different order of nodes")
	}
	diff := false
	for seed := 8; seed < 40 && !diff; seed++ {
		diff = !slices.Equal(a, order(seed))
	}
	if !diff {
		t.Error("no other seed gave a different order")
	}
}

// The collection's own generator must not move the targets of stop_machine.
func TestCollectEventsDoNotMoveStopTargets(t *testing.T) {
	stopped := func(events string) []string {
		d := &fakeDocker{}
		s, list := newSched(t, eventYAML(events), d)
		for _, m := range list.All() {
			m.Given = true
		}
		s.cfg.Collector = &fakeCollector{}
		for _, a := range s.cfg.Scenario.Timeline() {
			s.applyEvent(context.Background(), a)
		}
		s.Wait()
		got, _, _ := d.snapshot()
		slices.Sort(got)
		return got
	}
	plain := stopped("  - {at: 2ms, kind: stop_machine, target: {count: 2}}\n")
	withCollect := stopped("  - {at: 1ms, kind: collect_chronicle}\n  - {at: 2ms, kind: stop_machine, target: {count: 2}}\n")
	if !slices.Equal(plain, withCollect) {
		t.Errorf("stop targets %v became %v after adding a collection", plain, withCollect)
	}
}

func TestApplyCollectChronicleCallsCollector(t *testing.T) {
	s, list := newSched(t, eventYAML("  - {at: 90s, kind: collect_chronicle}\n"), &fakeDocker{})
	list.Get("east-1").Given = true
	c := &fakeCollector{}
	s.cfg.Collector = c
	s.applyEvent(context.Background(), s.cfg.Scenario.Timeline()[0])
	s.Wait()
	calls := c.snapshot()
	if len(calls) != 1 || calls[0].label != "01m30s" {
		t.Fatalf("calls = %+v, want one with label 01m30s", calls)
	}
	nodes := slices.Clone(calls[0].nodes)
	slices.Sort(nodes)
	if !slices.Equal(nodes, []string{"east-1", "west-1"}) {
		t.Errorf("nodes = %v", nodes)
	}
}

func TestApplyCollectWithoutCollectorIsSkipped(t *testing.T) {
	s, _ := newSched(t, eventYAML("  - {at: 1ms, kind: collect_chronicle}\n"), &fakeDocker{})
	s.applyEvent(context.Background(), s.cfg.Scenario.Timeline()[0]) // must not panic
	s.Wait()
}

// A failed collection mid-run loses only its own data: later events still run.
func TestRunGoesOnAfterAFailedCollection(t *testing.T) {
	d := &fakeDocker{}
	s, _ := newSched(t, eventYAML(
		"  - {at: 10ms, kind: collect_chronicle}\n"+
			"  - {at: 60ms, kind: stop_machine, target: {name: east-1}}\n"+
			"  - {at: 80ms, kind: collect_chronicle}\n"), d)
	c := &fakeCollector{err: errors.New("no node answered")}
	s.cfg.Collector = c
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for len(c.snapshot()) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	s.Wait()
	if got := len(c.snapshot()); got != 2 {
		t.Errorf("collections = %d, want 2", got)
	}
	if stopped, _, _ := d.snapshot(); !slices.Equal(stopped, []string{"east-1"}) {
		t.Errorf("stopped = %v, want [east-1] after a failed collection", stopped)
	}
}
