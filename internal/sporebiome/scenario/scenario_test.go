package scenario

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	okSpawning = "spawning: {every: 1s-2s}\n"
	okMachines = "machines:\n" +
		"  - {group: east, zone: a1, count: 2, class: mid}\n" +
		"  - {group: west, zone: a2, count: 2, class: small, first: true}\n"
)

func doc(parts ...string) string {
	return "name: t\nseed: 1\n" + strings.Join(parts, "")
}

func parse(t *testing.T, s string) *Scenario {
	t.Helper()
	sc, err := Parse(strings.NewReader(s))
	if err != nil {
		t.Fatalf("Parse() error: %v\n%s", err, s)
	}
	return sc
}

func TestParseValidScenario(t *testing.T) {
	sc := parse(t, doc(
		"duration: 20m\n",
		"network: {max_children_per_node: 4, active_list_size: 6, max_generation_depth: 9}\n",
		"spawning: {every: 1s-20s, per_opportunity: 2, decision_timeout: 7s}\n",
		okMachines,
		"events:\n",
		"  - {at: 5m, kind: stop_machine, target: {share: 30%}}\n",
		"  - {at: 50%, kind: partition, for: 3m}\n",
	))
	if sc.Name != "t" || sc.Seed != 1 || sc.Duration.D != 20*time.Minute {
		t.Errorf("header = %q %d %v", sc.Name, sc.Seed, sc.Duration.D)
	}
	if sc.Network != (Network{MaxChildrenPerNode: 4, ActiveListSize: 6, MaxGenerationDepth: 9}) {
		t.Errorf("Network = %+v", sc.Network)
	}
	sp := sc.Spawning
	if sp.Every.Min != time.Second || sp.Every.Max != 20*time.Second || sp.PerOpportunity != 2 || sp.DecisionTimeout.D != 7*time.Second {
		t.Errorf("Spawning = %+v", sp)
	}
	if len(sc.Events) != 2 {
		t.Fatalf("events = %d, want 2", len(sc.Events))
	}
}

func TestParseDefaults(t *testing.T) {
	sc := parse(t, doc(okSpawning, okMachines))
	if sc.Spawning.PerOpportunity != 1 {
		t.Errorf("per_opportunity = %d, want default 1", sc.Spawning.PerOpportunity)
	}
	if sc.Spawning.DecisionTimeout.D != 10*time.Second {
		t.Errorf("decision_timeout = %v, want default 10s", sc.Spawning.DecisionTimeout.D)
	}
}

func TestParseEmptyDocumentIsAnError(t *testing.T) {
	if _, err := Parse(strings.NewReader("")); err == nil {
		t.Fatal("Parse(\"\") error = nil, want an error")
	}
}

func TestLoadMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "nope.yaml")); err == nil {
		t.Fatal("Load() of a missing file error = nil")
	}
}

func TestLoadExampleScenario(t *testing.T) {
	sc, err := Load("../../../scenarios/stop-30-percent.yaml")
	if err != nil {
		t.Fatalf("Load(example) error: %v", err)
	}
	if got := len(sc.Specs()); got != 30 {
		t.Errorf("machines = %d, want 30", got)
	}
	if z := sc.Zones(); len(z) != 2 {
		t.Errorf("zones = %v, want 2", z)
	}
}

func TestLoadReadsFromDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.yaml")
	if err := os.WriteFile(path, []byte(doc(okSpawning, okMachines)), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err != nil {
		t.Fatalf("Load() error: %v", err)
	}
}

func TestParseRejects(t *testing.T) {
	stop := func(target string) string {
		return "events:\n  - {at: 1m, kind: stop_machine, target: " + target + "}\n"
	}
	tests := []struct {
		name string
		yaml string
		want string // substring of the error
	}{
		{"unknown top-level field", doc(okSpawning, okMachines, "bogus: 1\n"), "bogus"},
		{"unknown field in spawning", doc("spawning: {evry: 1s-2s}\n", okMachines), "evry"},
		{"unknown field in a group", doc(okSpawning, "machines:\n  - {group: g, zone: a, count: 1, class: mid, first: true, colour: red}\n"), "colour"},
		{"unknown field in an event", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: partition, for: 1m, speed: 3}\n"), "speed"},
		{"unknown field in network", doc(okSpawning, okMachines, "network: {max_kids: 3}\n"), "max_kids"},
		{"no name", "seed: 1\n" + okSpawning + okMachines, "name is required"},
		{"percent without duration", doc(okSpawning, okMachines, "events:\n  - {at: 50%, kind: partition, for: 1m}\n"), "needs duration"},
		{"partition ends after duration", doc("duration: 10m\n", okSpawning, okMachines, "events:\n  - {at: 9m, kind: partition, for: 2m}\n"), "ends after duration"},
		{"stop after duration", doc("duration: 10m\n", okSpawning, okMachines, stop("{share: 10%}")+"  - {at: 11m, kind: stop_machine, target: {count: 1}}\n"), "ends after duration"},
		{"no spawning", doc(okMachines), "spawning.every is required"},
		{"every min above max", doc("spawning: {every: 1m-1s}\n", okMachines), "larger than the second"},
		{"every lower bound zero", doc("spawning: {every: 0s-5s}\n", okMachines), "above zero"},
		{"every without dash", doc("spawning: {every: 5s}\n", okMachines), "1s-20s"},
		{"per_opportunity negative", doc("spawning: {every: 1s-2s, per_opportunity: -1}\n", okMachines), "per_opportunity"},
		{"no machines", doc(okSpawning), "at least one group"},
		{"no first group", doc(okSpawning, "machines:\n  - {group: g, zone: a, count: 1, class: mid}\n"), "exactly one group"},
		{"two first groups", doc(okSpawning, "machines:\n  - {group: g, zone: a, count: 1, class: mid, first: true}\n  - {group: h, zone: a, count: 1, class: mid, first: true}\n"), "exactly one group"},
		{"group without zone", doc(okSpawning, "machines:\n  - {group: g, count: 1, class: mid, first: true}\n"), "no zone"},
		{"duplicate group", doc(okSpawning, "machines:\n  - {group: g, zone: a, count: 1, class: mid, first: true}\n  - {group: g, zone: b, count: 1, class: mid}\n"), "appears twice"},
		{"group name not for Docker", doc(okSpawning, "machines:\n  - {group: \"East Coast\", zone: a, count: 1, class: mid, first: true}\n"), "valid Docker name"},
		{"zone name not for Docker", doc(okSpawning, "machines:\n  - {group: g, zone: \"a 1\", count: 1, class: mid, first: true}\n"), "valid Docker name"},
		{"group without name", doc(okSpawning, "machines:\n  - {zone: a, count: 1, class: mid, first: true}\n"), "no name"},
		{"count zero", doc(okSpawning, "machines:\n  - {group: g, zone: a, count: 0, class: mid, first: true}\n"), "count of at least 1"},
		{"bad class", doc(okSpawning, "machines:\n  - {group: g, zone: a, count: 1, class: huge, first: true}\n"), "class"},
		{"stop_machine without a target", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: stop_machine}\n"), "exactly one of"},
		{"stop_machine with two selectors", doc(okSpawning, okMachines, stop("{share: 10%, count: 1}")), "exactly one of"},
		{"stop_machine with an empty target", doc(okSpawning, okMachines, stop("{}")), "exactly one of"},
		{"stop_machine unknown name", doc(okSpawning, okMachines, stop("{name: nowhere-1}")), "no machine named"},
		{"stop_machine count zero", doc(okSpawning, okMachines, stop("{count: 0}")), "at least 1"},
		{"partition with a target", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: partition, for: 1m, target: {count: 1}}\n"), "no target"},
		{"partition without for", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: partition}\n"), "needs for"},
		{"partition with a single zone", doc(okSpawning, "machines:\n  - {group: g, zone: a, count: 1, class: mid, first: true}\n  - {group: h, zone: a, count: 1, class: mid}\n", "events:\n  - {at: 1m, kind: partition, for: 1m}\n"), "two zones"},
		{"for on stop_machine", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: stop_machine, for: 1m, target: {count: 1}}\n"), "only for partition"},
		{"unknown kind", doc(okSpawning, okMachines, "events:\n  - {at: 1m, kind: kill_process, target: {count: 1}}\n"), "unknown kind"},
		{"event without at", doc(okSpawning, okMachines, "events:\n  - {kind: partition, for: 1m}\n"), "at is required"},
		{"bad time", doc(okSpawning, okMachines, "events:\n  - {at: soonish, kind: partition, for: 1m}\n"), "bad time"},
		{"percent above 100", doc("duration: 10m\n", okSpawning, okMachines, "events:\n  - {at: 150%, kind: partition, for: 1m}\n"), "bad percent"},
		{"negative time", doc(okSpawning, okMachines, "events:\n  - {at: -3m, kind: partition, for: 1m}\n"), "bad time"},
		{"share without percent sign", doc(okSpawning, okMachines, stop("{share: 30}")), "must end with"},
		{"share zero", doc(okSpawning, okMachines, stop("{share: 0%}")), "bad share"},
		{"bad duration", doc("duration: tenminutes\n", okSpawning, okMachines), "bad duration"},
		{"negative decision_timeout", doc("spawning: {every: 1s-2s, decision_timeout: -5s}\n", okMachines), "negative"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse(strings.NewReader(tt.yaml))
			if err == nil {
				t.Fatalf("Parse() error = nil, want one containing %q", tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("Parse() error = %q, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestParseReportsEveryProblemAtOnce(t *testing.T) {
	_, err := Parse(strings.NewReader(doc(
		"spawning: {every: 5s-1s}\n",
		"machines:\n  - {group: g, count: 0, class: huge}\n",
	)))
	if err == nil {
		t.Fatal("Parse() error = nil")
	}
	var joined interface{ Unwrap() []error }
	if !errors.As(err, &joined) {
		t.Fatalf("error %T does not join several errors", err)
	}
	if n := len(joined.Unwrap()); n < 4 {
		t.Errorf("joined %d errors, want at least 4 (every, zone, count, class, first): %v", n, err)
	}
}

// Overlaps are the owner's business: the parser does not check them
// (structure/d2/5.2_scenario.md, decided 2026-11-12).
func TestParseAcceptsOverlappingAndSimultaneousEvents(t *testing.T) {
	parse(t, doc(okSpawning, okMachines,
		"events:\n",
		"  - {at: 1m, kind: partition, for: 5m}\n",
		"  - {at: 2m, kind: partition, for: 5m}\n",
		"  - {at: 1m, kind: stop_machine, target: {name: east-1}}\n",
		"  - {at: 1m, kind: stop_machine, target: {name: east-1}}\n",
	))
}

func TestParseMomentForms(t *testing.T) {
	sc := parse(t, doc("duration: 20m\n", okSpawning, okMachines,
		"events:\n  - {at: 3m, kind: partition, for: 1m}\n  - {at: 12.5%, kind: partition, for: 1m}\n"))
	a, b := sc.Events[0].At, sc.Events[1].At
	if a.IsPercent || a.Abs != 3*time.Minute || !a.Set {
		t.Errorf("at 3m = %+v", a)
	}
	if !b.IsPercent || b.Percent != 12.5 || !b.Set {
		t.Errorf("at 12.5%% = %+v", b)
	}
}

func TestTimelineResolvesPercentAndSortsStably(t *testing.T) {
	sc := parse(t, doc("duration: 20m\n", okSpawning, okMachines,
		"events:\n",
		"  - {at: 50%, kind: partition, for: 3m}\n",
		"  - {at: 5m, kind: stop_machine, target: {name: east-1}}\n",
		"  - {at: 5m, kind: stop_machine, target: {name: east-2}}\n",
	))
	tl := sc.Timeline()
	if len(tl) != 3 {
		t.Fatalf("timeline = %d events, want 3", len(tl))
	}
	wantAt := []time.Duration{5 * time.Minute, 5 * time.Minute, 10 * time.Minute}
	for i, a := range tl {
		if a.At != wantAt[i] {
			t.Errorf("timeline[%d].At = %v, want %v", i, a.At, wantAt[i])
		}
	}
	if tl[0].Target.Name != "east-1" || tl[1].Target.Name != "east-2" {
		t.Errorf("events at the same moment lost their file order: %q then %q", tl[0].Target.Name, tl[1].Target.Name)
	}
	if tl[2].Kind != KindPartition || tl[2].For != 3*time.Minute {
		t.Errorf("partition action = %+v", tl[2])
	}
}

func TestSpecsNamesFirstAndSorting(t *testing.T) {
	sc := parse(t, doc(okSpawning, "machines:\n"+
		"  - {group: west, zone: a2, count: 11, class: small, first: true}\n"+
		"  - {group: east, zone: a1, count: 2, class: big}\n"))
	specs := sc.Specs()
	if len(specs) != 13 {
		t.Fatalf("specs = %d, want 13", len(specs))
	}
	for i := 1; i < len(specs); i++ {
		if specs[i-1].Name >= specs[i].Name {
			t.Fatalf("specs not sorted by name at %d: %q before %q", i, specs[i-1].Name, specs[i].Name)
		}
	}
	firsts := 0
	for _, m := range specs {
		if m.First {
			firsts++
			if m.Name != "west-1" {
				t.Errorf("first machine = %q, want west-1", m.Name)
			}
		}
	}
	if firsts != 1 {
		t.Errorf("first machines = %d, want exactly 1", firsts)
	}
	byName := map[string]MachineSpec{}
	for _, m := range specs {
		byName[m.Name] = m
	}
	if m := byName["east-2"]; m.Zone != "a1" || m.Class != ClassBig || m.Group != "east" {
		t.Errorf("east-2 = %+v", m)
	}
	if names := sc.MachineNames(); len(names) != 13 || names[0] != "east-1" {
		t.Errorf("MachineNames() = %v", names)
	}
}

func TestZonesSortedAndUnique(t *testing.T) {
	sc := parse(t, doc(okSpawning, "machines:\n"+
		"  - {group: c, zone: z2, count: 1, class: mid, first: true}\n"+
		"  - {group: b, zone: z1, count: 1, class: mid}\n"+
		"  - {group: a, zone: z2, count: 1, class: mid}\n"))
	z := sc.Zones()
	if len(z) != 2 || z[0] != "z1" || z[1] != "z2" {
		t.Errorf("Zones() = %v, want [z1 z2]", z)
	}
}

func TestClassLimits(t *testing.T) {
	small, mid, big := ClassLimits(ClassSmall), ClassLimits(ClassMid), ClassLimits(ClassBig)
	if small.CPUs >= mid.CPUs || mid.CPUs >= big.CPUs {
		t.Errorf("CPUs not increasing: %v %v %v", small.CPUs, mid.CPUs, big.CPUs)
	}
	if small.MemoryBytes >= mid.MemoryBytes || mid.MemoryBytes >= big.MemoryBytes {
		t.Errorf("memory not increasing: %v %v %v", small.MemoryBytes, mid.MemoryBytes, big.MemoryBytes)
	}
	if got := ClassLimits("huge"); got != (Limits{}) {
		t.Errorf("unknown class limits = %+v, want zero", got)
	}
}
