// Package machines is the biome's list of machines in memory: name, zone,
// class and marks (given to a norn, reserved by an open offer, stopped). It does not know whether a
// node lives on a machine. The scheduler is its only user, so it has no locks.
package machines

import (
	"math"
	"math/rand/v2"
	"sort"

	"sporemachine/internal/sporebiome/scenario"
)

type Machine struct {
	scenario.MachineSpec
	Given    bool // a norn confirmed an installation here
	Reserved bool // an offer is out and not answered yet
	Stopped  bool // stop_machine was applied
}

type List struct {
	all    []*Machine // sorted by name
	byName map[string]*Machine
}

// New builds the list from the scenario; the first machine is marked given at once.
func New(specs []scenario.MachineSpec) *List {
	l := &List{byName: make(map[string]*Machine, len(specs))}
	for _, sp := range specs {
		m := &Machine{MachineSpec: sp, Given: sp.First}
		l.all = append(l.all, m)
		l.byName[sp.Name] = m
	}
	sort.Slice(l.all, func(i, j int) bool { return l.all[i].Name < l.all[j].Name })
	return l
}

func (l *List) All() []*Machine { return l.all }

func (l *List) Get(name string) *Machine { return l.byName[name] }

// PickFree chooses a machine that is not given, reserved or stopped, using rng.
// The zone is not considered. It returns nil when none is free.
func (l *List) PickFree(rng *rand.Rand) *Machine {
	var free []*Machine
	for _, m := range l.all {
		if !m.Given && !m.Reserved && !m.Stopped {
			free = append(free, m)
		}
	}
	if len(free) == 0 {
		return nil
	}
	return free[rng.IntN(len(free))]
}

// Targets chooses the machines an event acts on, among ALL machines of the
// scenario (sorted by name), with rng. A share is rounded to the nearest whole
// machine, at least one.
func (l *List) Targets(rng *rand.Rand, t scenario.Target) []*Machine {
	switch {
	case t.Name != "":
		if m := l.byName[t.Name]; m != nil {
			return []*Machine{m}
		}
		return nil
	case t.Share != nil:
		n := int(math.Round(float64(len(l.all)) * t.Share.Percent / 100))
		return l.pick(rng, max(n, 1))
	case t.Count != nil:
		return l.pick(rng, *t.Count)
	}
	return nil
}

func (l *List) pick(rng *rand.Rand, n int) []*Machine {
	n = min(n, len(l.all))
	out := make([]*Machine, 0, n)
	for _, i := range rng.Perm(len(l.all))[:n] {
		out = append(out, l.all[i])
	}
	return out
}
