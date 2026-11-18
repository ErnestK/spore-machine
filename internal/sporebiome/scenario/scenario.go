// Package scenario reads and checks one sporebiome scenario file (YAML).
// The parser is strict: an unknown field is an error, and any error stops the
// launch before anything is created (structure/d2/5.2_scenario.md).
package scenario

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Event kinds.
const (
	KindStopMachine      = "stop_machine"
	KindPartition        = "partition"
	KindCollectChronicle = "collect_chronicle"
)

// Machine classes.
const (
	ClassSmall = "small"
	ClassMid   = "mid"
	ClassBig   = "big"
)

type Scenario struct {
	Name     string   `yaml:"name"`
	Seed     int64    `yaml:"seed"`
	Duration Duration `yaml:"duration"`
	Network  Network  `yaml:"network"`
	Spawning Spawning `yaml:"spawning"`
	Machines []Group  `yaml:"machines"`
	Events   []Event  `yaml:"events"`
}

// Network holds the parameters the biome hands to Primogenitor (they go into Genesis).
type Network struct {
	MaxChildrenPerNode int      `yaml:"max_children_per_node"`
	ActiveListSize     int      `yaml:"active_list_size"`
	MaxGenerationDepth int      `yaml:"max_generation_depth"`
	MetricsInterval    Duration `yaml:"metrics_interval"` // 0 = the network default (3m, ADR 039)
}

// Spawning sets the rhythm of births in place of norn's own timer.
type Spawning struct {
	Every           Range    `yaml:"every"`
	PerOpportunity  int      `yaml:"per_opportunity"`
	DecisionTimeout Duration `yaml:"decision_timeout"`
}

type Group struct {
	Group string `yaml:"group"`
	Zone  string `yaml:"zone"`
	Count int    `yaml:"count"`
	Class string `yaml:"class"`
	First bool   `yaml:"first"`
}

type Event struct {
	At     Moment   `yaml:"at"`
	Kind   string   `yaml:"kind"`
	For    Duration `yaml:"for"`
	Target *Target  `yaml:"target"`
}

// Target picks machines: exactly one of Share, Count, Name is set.
type Target struct {
	Share *Share `yaml:"share"`
	Count *int   `yaml:"count"`
	Name  string `yaml:"name"`
}

// Duration is a Go duration written as "3m" in YAML.
type Duration struct{ D time.Duration }

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("line %d: bad duration %q", n.Line, s)
	}
	if v < 0 {
		return fmt.Errorf("line %d: negative duration %q", n.Line, s)
	}
	d.D = v
	return nil
}

// Moment is a time in the scenario: "3m" from the start, or "30%" of duration.
type Moment struct {
	Abs       time.Duration
	Percent   float64
	IsPercent bool
	Set       bool
}

func (m *Moment) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return err
	}
	if p, ok := strings.CutSuffix(s, "%"); ok {
		v, err := strconv.ParseFloat(p, 64)
		if err != nil || v < 0 || v > 100 {
			return fmt.Errorf("line %d: bad percent %q", n.Line, s)
		}
		*m = Moment{Percent: v, IsPercent: true, Set: true}
		return nil
	}
	v, err := time.ParseDuration(s)
	if err != nil || v < 0 {
		return fmt.Errorf("line %d: bad time %q (want 3m or 30%%)", n.Line, s)
	}
	*m = Moment{Abs: v, Set: true}
	return nil
}

// Share is a percentage of all machines of the scenario, written "30%".
type Share struct{ Percent float64 }

func (s *Share) UnmarshalYAML(n *yaml.Node) error {
	var str string
	if err := n.Decode(&str); err != nil {
		return err
	}
	p, ok := strings.CutSuffix(str, "%")
	if !ok {
		return fmt.Errorf("line %d: share %q must end with %%", n.Line, str)
	}
	v, err := strconv.ParseFloat(p, 64)
	if err != nil || v <= 0 || v > 100 {
		return fmt.Errorf("line %d: bad share %q", n.Line, str)
	}
	s.Percent = v
	return nil
}

// Range is a random interval written "1s-20s".
type Range struct {
	Min, Max time.Duration
	Set      bool
}

func (r *Range) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return err
	}
	lo, hi, ok := strings.Cut(s, "-")
	if !ok {
		return fmt.Errorf("line %d: range %q must look like 1s-20s", n.Line, s)
	}
	min, err1 := time.ParseDuration(lo)
	max, err2 := time.ParseDuration(hi)
	if err1 != nil || err2 != nil || min < 0 {
		return fmt.Errorf("line %d: bad range %q", n.Line, s)
	}
	*r = Range{Min: min, Max: max, Set: true}
	return nil
}

// Load reads and checks the scenario file at path.
func Load(path string) (*Scenario, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("scenario: %w", err)
	}
	defer f.Close()
	return Parse(f)
}

// Parse reads and checks a scenario from r.
func Parse(r io.Reader) (*Scenario, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("scenario: %w", err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var s Scenario
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("scenario: %w", err)
	}
	s.applyDefaults()
	if err := s.validate(); err != nil {
		return nil, fmt.Errorf("scenario: %w", err)
	}
	return &s, nil
}

// Defaults for fields the file may leave out. decision_timeout is TBD in d2;
// 10s is the example value there.
const (
	defaultPerOpportunity  = 1
	defaultDecisionTimeout = 10 * time.Second
)

func (s *Scenario) applyDefaults() {
	if s.Spawning.PerOpportunity == 0 {
		s.Spawning.PerOpportunity = defaultPerOpportunity
	}
	if s.Spawning.DecisionTimeout.D == 0 {
		s.Spawning.DecisionTimeout.D = defaultDecisionTimeout
	}
}

func (s *Scenario) validate() error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	if s.Name == "" {
		add("name is required")
	} else if !dockerName.MatchString(s.Name) {
		// The name becomes the run's directory under --results.
		add("name %q may only have letters, digits, _ . - (it names the run's directory)", s.Name)
	}
	if !s.Spawning.Every.Set {
		add("spawning.every is required")
	} else if s.Spawning.Every.Min > s.Spawning.Every.Max {
		add("spawning.every: the first bound is larger than the second")
	} else if s.Spawning.Every.Min <= 0 {
		add("spawning.every: the lower bound must be above zero")
	}
	if s.Spawning.PerOpportunity < 1 {
		add("spawning.per_opportunity must be at least 1")
	}
	// Genesis carries whole seconds, so anything else would silently change.
	if mi := s.Network.MetricsInterval.D; mi != 0 && (mi < time.Second || mi%time.Second != 0) {
		add("network.metrics_interval must be whole seconds, at least 1s")
	}

	if len(s.Machines) == 0 {
		add("machines: at least one group is required")
	}
	groups := map[string]bool{}
	zones := map[string]bool{}
	firsts := 0
	for _, g := range s.Machines {
		switch {
		case g.Group == "":
			add("machines: a group has no name")
		case !dockerName.MatchString(g.Group):
			add("machines: group %q is not a valid Docker name (letters, digits, _ . -)", g.Group)
		case groups[g.Group]:
			add("machines: group %q appears twice (machine names would collide)", g.Group)
		}
		groups[g.Group] = true
		if g.Zone == "" {
			add("machines: group %q has no zone", g.Group)
		} else if !dockerName.MatchString(g.Zone) {
			add("machines: zone %q is not a valid Docker name (letters, digits, _ . -)", g.Zone)
		}
		zones[g.Zone] = true
		if g.Count < 1 {
			add("machines: group %q needs count of at least 1", g.Group)
		}
		switch g.Class {
		case ClassSmall, ClassMid, ClassBig:
		default:
			add("machines: group %q has class %q (want small, mid or big)", g.Group, g.Class)
		}
		if g.First {
			firsts++
		}
	}
	if firsts != 1 {
		add("machines: exactly one group must have first: true, found %d", firsts)
	}

	names := map[string]bool{}
	for _, name := range s.MachineNames() {
		names[name] = true
	}
	percentUsed := false
	for i, e := range s.Events {
		where := fmt.Sprintf("events[%d]", i)
		if !e.At.Set {
			add("%s: at is required", where)
			continue
		}
		if e.At.IsPercent {
			percentUsed = true
		}
		switch e.Kind {
		case KindStopMachine:
			if e.For.D != 0 {
				add("%s: for is only for partition", where)
			}
			if e.Target == nil || e.Target.selected() != 1 {
				add("%s: stop_machine needs exactly one of share, count, name", where)
			} else if e.Target.Name != "" && !names[e.Target.Name] {
				add("%s: no machine named %q", where, e.Target.Name)
			} else if e.Target.Count != nil && *e.Target.Count < 1 {
				add("%s: count must be at least 1", where)
			}
		case KindPartition:
			if e.Target != nil {
				add("%s: partition takes no target (all zones are cut from each other)", where)
			}
			if e.For.D <= 0 {
				add("%s: partition needs for (how long the cut lasts)", where)
			}
			if len(zones) < 2 {
				add("%s: partition needs at least two zones", where)
			}
		case KindCollectChronicle:
			if e.Target != nil {
				add("%s: collect_chronicle takes no target", where)
			}
			if e.For.D != 0 {
				add("%s: for is only for partition", where)
			}
		default:
			add("%s: unknown kind %q (want stop_machine, partition or collect_chronicle)", where, e.Kind)
		}
	}
	if percentUsed && s.Duration.D == 0 {
		add("a time in percent needs duration")
	}
	if s.Duration.D > 0 {
		for i, e := range s.Events {
			if e.At.Set && s.at(e)+e.For.D > s.Duration.D {
				add("events[%d]: ends after duration (%s)", i, s.Duration.D)
			}
		}
	}
	return errors.Join(errs...)
}

// dockerName is the character set Docker accepts in container and network names.
var dockerName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)

func (t *Target) selected() int {
	n := 0
	if t.Share != nil {
		n++
	}
	if t.Count != nil {
		n++
	}
	if t.Name != "" {
		n++
	}
	return n
}

// at is the absolute time of an event from the start of the scenario.
func (s *Scenario) at(e Event) time.Duration {
	if e.At.IsPercent {
		return time.Duration(float64(s.Duration.D) * e.At.Percent / 100)
	}
	return e.At.Abs
}

// MachineSpec is one machine of the scenario.
type MachineSpec struct {
	Name, Group, Zone, Class string
	First                    bool
}

// Specs lists every machine, sorted by name. The machines of a group are
// named group-1, group-2 and so on; the first machine of the group with
// first: true is the one Primogenitor installs the first node into.
func (s *Scenario) Specs() []MachineSpec {
	var out []MachineSpec
	for _, g := range s.Machines {
		for i := 1; i <= g.Count; i++ {
			out = append(out, MachineSpec{
				Name:  g.Group + "-" + strconv.Itoa(i),
				Group: g.Group,
				Zone:  g.Zone,
				Class: g.Class,
				First: g.First && i == 1,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *Scenario) MachineNames() []string {
	specs := s.Specs()
	names := make([]string, len(specs))
	for i, m := range specs {
		names[i] = m.Name
	}
	return names
}

// Zones returns the zone names, sorted.
func (s *Scenario) Zones() []string {
	seen := map[string]bool{}
	var out []string
	for _, g := range s.Machines {
		if !seen[g.Zone] {
			seen[g.Zone] = true
			out = append(out, g.Zone)
		}
	}
	sort.Strings(out)
	return out
}

// Action is one event with its absolute time, ready for the scheduler.
type Action struct {
	At     time.Duration
	Kind   string
	For    time.Duration
	Target Target
}

// Timeline returns the events sorted by absolute time. Events at the same
// moment keep the order they have in the file.
func (s *Scenario) Timeline() []Action {
	out := make([]Action, 0, len(s.Events))
	for _, e := range s.Events {
		a := Action{At: s.at(e), Kind: e.Kind, For: e.For.D}
		if e.Target != nil {
			a.Target = *e.Target
		}
		out = append(out, a)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At < out[j].At })
	return out
}

// Limits is the CPU and memory limit of a machine class. The values are TBD in
// the design; these are the working ones.
type Limits struct {
	CPUs        float64
	MemoryBytes int64
}

const mib = 1 << 20

var classLimits = map[string]Limits{
	ClassSmall: {CPUs: 0.25, MemoryBytes: 96 * mib},
	ClassMid:   {CPUs: 0.5, MemoryBytes: 192 * mib},
	ClassBig:   {CPUs: 1.0, MemoryBytes: 384 * mib},
}

// ClassLimits returns the limits for a class name.
func ClassLimits(class string) Limits { return classLimits[class] }
