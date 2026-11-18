package machines

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"sporemachine/internal/sporebiome/scenario"
)

func specs(n int, firstName string) []scenario.MachineSpec {
	var out []scenario.MachineSpec
	for i := 1; i <= n; i++ {
		name := fmt.Sprintf("m-%d", i)
		out = append(out, scenario.MachineSpec{Name: name, Group: "m", Zone: "a", Class: "mid", First: name == firstName})
	}
	return out
}

func rng(seed uint64) *rand.Rand { return rand.New(rand.NewPCG(seed, 1)) }

func names(ms []*Machine) []string {
	var out []string
	for _, m := range ms {
		out = append(out, m.Name)
	}
	return out
}

func TestNewMarksFirstMachineGiven(t *testing.T) {
	l := New(specs(3, "m-2"))
	for _, m := range l.All() {
		if want := m.Name == "m-2"; m.Given != want {
			t.Errorf("%s Given = %v, want %v", m.Name, m.Given, want)
		}
	}
}

func TestNewSortsByNameAndIndexes(t *testing.T) {
	in := []scenario.MachineSpec{{Name: "b"}, {Name: "c"}, {Name: "a"}}
	l := New(in)
	if got := names(l.All()); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("All() = %v, want sorted", got)
	}
	if l.Get("b") == nil || l.Get("zzz") != nil {
		t.Error("Get() does not find known / unknown names correctly")
	}
}

func TestPickFreeSkipsGivenReservedStopped(t *testing.T) {
	l := New(specs(4, "m-1")) // m-1 given
	l.Get("m-2").Reserved = true
	l.Get("m-3").Stopped = true
	for i := 0; i < 50; i++ {
		got := l.PickFree(rng(uint64(i)))
		if got == nil || got.Name != "m-4" {
			t.Fatalf("PickFree() = %v, want only m-4", got)
		}
	}
}

func TestPickFreeNoneFree(t *testing.T) {
	l := New(specs(2, "m-1"))
	l.Get("m-2").Given = true
	if got := l.PickFree(rng(1)); got != nil {
		t.Errorf("PickFree() = %v, want nil", got.Name)
	}
}

func TestPickFreeDeterministicBySeed(t *testing.T) {
	pick := func(seed uint64) []string {
		l := New(specs(20, ""))
		r := rng(seed)
		var out []string
		for i := 0; i < 8; i++ {
			out = append(out, l.PickFree(r).Name)
		}
		return out
	}
	if a, b := pick(7), pick(7); !slices.Equal(a, b) {
		t.Errorf("same seed, different picks: %v vs %v", a, b)
	}
	if a, b := pick(7), pick(8); slices.Equal(a, b) {
		t.Errorf("different seeds gave the same picks: %v", a)
	}
}

func TestTargetsShareRounding(t *testing.T) {
	tests := []struct {
		name    string
		total   int
		percent float64
		want    int
	}{
		{"30 percent of 30", 30, 30, 9},
		{"half of 7 rounds to 4", 7, 50, 4},
		{"tiny share still picks one", 10, 1, 1},
		{"all machines", 5, 100, 5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := New(specs(tt.total, ""))
			got := l.Targets(rng(1), scenario.Target{Share: &scenario.Share{Percent: tt.percent}})
			if len(got) != tt.want {
				t.Errorf("targets = %d, want %d", len(got), tt.want)
			}
		})
	}
}

func TestTargetsCountNameAndCap(t *testing.T) {
	l := New(specs(5, ""))
	three := 3
	if got := l.Targets(rng(1), scenario.Target{Count: &three}); len(got) != 3 {
		t.Errorf("count 3 -> %d targets", len(got))
	}
	ten := 10
	if got := l.Targets(rng(1), scenario.Target{Count: &ten}); len(got) != 5 {
		t.Errorf("count 10 of 5 machines -> %d targets, want 5 (capped)", len(got))
	}
	if got := l.Targets(rng(1), scenario.Target{Name: "m-4"}); len(got) != 1 || got[0].Name != "m-4" {
		t.Errorf("name m-4 -> %v", names(got))
	}
	if got := l.Targets(rng(1), scenario.Target{Name: "nope"}); got != nil {
		t.Errorf("unknown name -> %v, want nil", names(got))
	}
	if got := l.Targets(rng(1), scenario.Target{}); got != nil {
		t.Errorf("empty target -> %v, want nil", names(got))
	}
}

func TestTargetsAreDistinctAndDeterministic(t *testing.T) {
	l := New(specs(30, "m-1"))
	pick := func(seed uint64) []string {
		return names(l.Targets(rng(seed), scenario.Target{Share: &scenario.Share{Percent: 40}}))
	}
	a := pick(3)
	seen := map[string]bool{}
	for _, n := range a {
		if seen[n] {
			t.Fatalf("machine %s chosen twice: %v", n, a)
		}
		seen[n] = true
	}
	if !slices.Equal(a, pick(3)) {
		t.Error("same seed gave different targets")
	}
	if slices.Equal(a, pick(4)) {
		t.Error("different seeds gave the same targets")
	}
}

// Targets are chosen among ALL machines, also given or stopped ones: the
// scenario does not follow where nodes live (structure/d2/5.1 section 6).
func TestTargetsIncludeGivenAndStoppedMachines(t *testing.T) {
	l := New(specs(3, "m-1"))
	l.Get("m-2").Stopped = true
	got := l.Targets(rng(1), scenario.Target{Share: &scenario.Share{Percent: 100}})
	if len(got) != 3 {
		t.Errorf("share 100%% picked %d of 3 machines", len(got))
	}
}
