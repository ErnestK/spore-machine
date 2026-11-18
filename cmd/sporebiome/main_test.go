package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	cerrdefs "github.com/containerd/errdefs"

	"sporemachine/internal/dockerctl"
	"sporemachine/internal/sporebiome/scenario"
)

type fakeDocker struct {
	mu       sync.Mutex
	calls    []string
	machines []dockerctl.MachineSpec
	// errors by object name
	netErr     map[string]error
	machineErr map[string]error
}

func (f *fakeDocker) rec(format string, a ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf(format, a...))
}

func (f *fakeDocker) CreateNetwork(_ context.Context, name string) error {
	f.rec("create-net %s", name)
	return f.netErr[name]
}
func (f *fakeDocker) RemoveNetwork(_ context.Context, name string) error {
	f.rec("remove-net %s", name)
	return nil
}
func (f *fakeDocker) CreateMachine(_ context.Context, spec dockerctl.MachineSpec) error {
	f.rec("create-machine %s", spec.Name)
	f.mu.Lock()
	f.machines = append(f.machines, spec)
	f.mu.Unlock()
	return f.machineErr[spec.Name]
}
func (f *fakeDocker) RemoveMachine(_ context.Context, name string) error {
	f.rec("remove-machine %s", name)
	return nil
}
func (f *fakeDocker) StopMachine(_ context.Context, name string) error {
	f.rec("stop-machine %s", name)
	return nil
}
func (f *fakeDocker) Connect(_ context.Context, network, machine string) error {
	f.rec("connect %s %s", network, machine)
	return nil
}

func (f *fakeDocker) log() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

const testScenario = `
name: t
seed: 1
spawning: {every: 1s-2s}
machines:
  - {group: east, zone: a1, count: 2, class: big}
  - {group: west, zone: a2, count: 1, class: small, first: true}
`

func load(t *testing.T) *scenario.Scenario {
	t.Helper()
	sc, err := scenario.Parse(strings.NewReader(testScenario))
	if err != nil {
		t.Fatal(err)
	}
	return sc
}

func TestBuildWorldCreatesNetworksThenMachinesWithLimits(t *testing.T) {
	d := &fakeDocker{}
	var w world
	if err := buildWorld(context.Background(), d, load(t), "alpine:3.20", &w); err != nil {
		t.Fatalf("buildWorld() error: %v", err)
	}
	want := []string{
		"create-net sporebiome-common", "create-net sporebiome-zone-a1", "create-net sporebiome-zone-a2",
		"create-machine east-1", "create-machine east-2", "create-machine west-1",
	}
	if got := d.log(); !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
	if !slices.Equal(w.containers, []string{"east-1", "east-2", "west-1"}) || len(w.networks) != 3 {
		t.Errorf("world = %+v", w)
	}
	byName := map[string]dockerctl.MachineSpec{}
	for _, m := range d.machines {
		byName[m.Name] = m
	}
	east, west := byName["east-1"], byName["west-1"]
	if !slices.Equal(east.Networks, []string{"sporebiome-common", "sporebiome-zone-a1"}) {
		t.Errorf("east-1 networks = %v: a machine sits in the common network and its zone's", east.Networks)
	}
	if east.Image != "alpine:3.20" || !east.MountSocket {
		t.Errorf("east-1 = %+v: want the image and the Docker socket mounted", east)
	}
	if west.CPUs >= east.CPUs || west.MemoryBytes >= east.MemoryBytes {
		t.Errorf("limits of a small machine (%v CPU, %d B) are not below a big one's (%v, %d)", west.CPUs, west.MemoryBytes, east.CPUs, east.MemoryBytes)
	}
}

// A name that is already taken belongs to somebody else: never record it, so
// cleanup never removes it.
func TestBuildWorldNameInUseIsNotOurs(t *testing.T) {
	conflict := fmt.Errorf("create: %w", cerrdefs.ErrConflict)

	d := &fakeDocker{machineErr: map[string]error{"east-2": conflict}}
	var w world
	if err := buildWorld(context.Background(), d, load(t), "img", &w); err == nil {
		t.Fatal("buildWorld() with a taken machine name returned nil error")
	}
	if !slices.Equal(w.containers, []string{"east-1"}) {
		t.Errorf("recorded containers %v, want only east-1 (east-2 belongs to somebody else)", w.containers)
	}

	d2 := &fakeDocker{netErr: map[string]error{"sporebiome-common": conflict}}
	var w2 world
	if err := buildWorld(context.Background(), d2, load(t), "img", &w2); err == nil {
		t.Fatal("buildWorld() with a taken network name returned nil error")
	}
	if len(w2.networks) != 0 || len(w2.containers) != 0 {
		t.Errorf("recorded %+v for a taken network name, want nothing", w2)
	}
	if got := d2.log(); len(got) != 1 {
		t.Errorf("calls = %v: nothing may be created after the first conflict", got)
	}
}

// Any other failure may leave a half-created object of ours behind: record it.
func TestBuildWorldOtherFailureIsRecordedForCleanup(t *testing.T) {
	d := &fakeDocker{machineErr: map[string]error{"east-2": errors.New("start failed")}}
	var w world
	if err := buildWorld(context.Background(), d, load(t), "img", &w); err == nil {
		t.Fatal("buildWorld() returned nil error")
	}
	if !slices.Equal(w.containers, []string{"east-1", "east-2"}) {
		t.Errorf("recorded %v, want east-1 and the half-created east-2", w.containers)
	}
}

func TestShutdownWorldRemovesOnlyWhatWeCreated(t *testing.T) {
	d := &fakeDocker{}
	w := &world{containers: []string{"east-1", "west-1"}, networks: []string{"sporebiome-common", "sporebiome-zone-a1"}}
	shutdownWorld(d, w, false)
	want := []string{
		"remove-machine east-1", "remove-machine west-1",
		"remove-net sporebiome-zone-a1", "remove-net sporebiome-common", // networks in reverse order of creation
	}
	if got := d.log(); !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}
}

func TestShutdownWorldKeepStopsAndLeavesEverything(t *testing.T) {
	d := &fakeDocker{}
	w := &world{containers: []string{"east-1", "west-1"}, networks: []string{"sporebiome-common"}}
	shutdownWorld(d, w, true)
	want := []string{
		"connect sporebiome-common east-1", "connect sporebiome-common west-1", // nothing is left cut
		"stop-machine east-1", "stop-machine west-1",
	}
	if got := d.log(); !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v (no removals with --keep)", got, want)
	}
}

func TestShutdownWorldWithNothingCreatedTouchesNothing(t *testing.T) {
	d := &fakeDocker{}
	shutdownWorld(d, &world{}, false)
	shutdownWorld(d, &world{}, true)
	if got := d.log(); len(got) != 0 {
		t.Errorf("calls = %v, want none", got)
	}
}

func TestBuildWorldStopsOnCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d := &fakeDocker{netErr: map[string]error{"sporebiome-common": ctx.Err()}}
	var w world
	if err := buildWorld(ctx, d, load(t), "img", &w); err == nil {
		t.Fatal("buildWorld() with a cancelled context returned nil error")
	}
	// The daemon may still have finished the request: the name is recorded so
	// cleanup tries to remove it.
	if !slices.Equal(w.networks, []string{"sporebiome-common"}) {
		t.Errorf("recorded networks %v, want the one that was being created", w.networks)
	}
}
