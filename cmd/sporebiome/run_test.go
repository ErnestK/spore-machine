package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/nacl/box"

	"sporemachine/internal/ownersettings"
	"sporemachine/internal/sporebiome/machines"
	"sporemachine/internal/sporebiome/scenario"
)

// recCollector writes its call into the fake Docker's log, so the order of
// healing, collecting and teardown is visible in one list.
type recCollector struct {
	d     *fakeDocker
	err   error
	nodes []string
}

func (c *recCollector) Collect(_ context.Context, label string, nodes []string) error {
	c.d.rec("collect %s", label)
	c.nodes = nodes
	return c.err
}

func worldOf(sc *scenario.Scenario) *world {
	w := &world{networks: []string{commonNet}}
	for _, m := range sc.Specs() {
		w.containers = append(w.containers, m.Name)
	}
	return w
}

func TestFinishHealsThenCollectsThenRemoves(t *testing.T) {
	sc := load(t)
	list := machines.New(sc.Specs())
	list.Get("east-2").Stopped = true
	d := &fakeDocker{}
	c := &recCollector{d: d}
	if err := finish(d, list, c, []string{"west-1"}, worldOf(sc), false); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"connect sporebiome-common east-1", "connect sporebiome-common west-1", // stopped east-2 is not touched
		"collect final",
		"remove-machine east-1", "remove-machine east-2", "remove-machine west-1",
		"remove-net sporebiome-common",
	}
	if got := d.log(); !slices.Equal(got, want) {
		t.Errorf("calls =\n%v\nwant\n%v", got, want)
	}
	if !slices.Equal(c.nodes, []string{"west-1"}) {
		t.Errorf("collector got nodes %v", c.nodes)
	}
}

func TestFinishFailedCollectionRemovesWorldEvenWithKeep(t *testing.T) {
	sc := load(t)
	d := &fakeDocker{}
	err := finish(d, machines.New(sc.Specs()), &recCollector{d: d, err: errors.New("no node answered")}, nil, worldOf(sc), true)
	if err == nil {
		t.Fatal("a failed final collection must be returned (non-zero exit)")
	}
	calls := d.log()
	for _, name := range []string{"east-1", "east-2", "west-1"} {
		if !slices.Contains(calls, "remove-machine "+name) {
			t.Errorf("%s not removed despite the failed collection: %v", name, calls)
		}
	}
	if !slices.Contains(calls, "remove-net sporebiome-common") {
		t.Errorf("network not removed: %v", calls)
	}
}

func TestFinishKeepAfterGoodCollectionKeepsWorld(t *testing.T) {
	sc := load(t)
	d := &fakeDocker{}
	if err := finish(d, machines.New(sc.Specs()), &recCollector{d: d}, nil, worldOf(sc), true); err != nil {
		t.Fatal(err)
	}
	for _, c := range d.log() {
		if strings.HasPrefix(c, "remove-") {
			t.Errorf("--keep removed something: %s", c)
		}
	}
}

func TestWaitEndByDuration(t *testing.T) {
	start := time.Now()
	if got := waitEnd(context.Background(), 50*time.Millisecond); got != "duration is over" {
		t.Errorf("reason = %q", got)
	}
	if took := time.Since(start); took < 50*time.Millisecond || took > time.Second {
		t.Errorf("ended after %s, want about 50ms", took)
	}
}

func TestWaitEndBySignalBeforeDuration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	if got := waitEnd(ctx, time.Hour); got != "signal" {
		t.Errorf("reason = %q", got)
	}
	if time.Since(start) > time.Second {
		t.Error("an early signal did not end the run")
	}
}

func TestWaitEndWithoutDurationOnlyBySignal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan string)
	go func() { done <- waitEnd(ctx, 0) }()
	select {
	case r := <-done:
		t.Fatalf("ended by itself without duration: %q", r)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	if r := <-done; r != "signal" {
		t.Errorf("reason = %q", r)
	}
}

func TestMakeRunDir(t *testing.T) {
	results := t.TempDir()
	scenarioPath := filepath.Join(t.TempDir(), "smoke-small.yaml")
	if err := os.WriteFile(scenarioPath, []byte("name: smoke-small\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 11, 18, 12, 0, 5, 0, time.FixedZone("x", 3*3600))
	dir, err := makeRunDir(results, "smoke-small", scenarioPath, start)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(results, "2026-11-18T090005Z_smoke-small"); dir != want {
		t.Errorf("dir = %s, want %s (UTC)", dir, want)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "smoke-small.yaml")); err != nil || string(data) != "name: smoke-small\n" {
		t.Errorf("scenario copy = %q, %v", data, err)
	}

	// An existing run directory is never reused, so earlier results survive.
	marker := filepath.Join(dir, "README.md")
	if err := os.WriteFile(marker, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := makeRunDir(results, "smoke-small", scenarioPath, start); err == nil {
		t.Error("an existing run directory was accepted")
	}
	if data, _ := os.ReadFile(marker); string(data) != "keep me" {
		t.Error("existing run directory changed")
	}
}

func TestMakeRunDirNeedsResultsDirectory(t *testing.T) {
	if _, err := makeRunDir(filepath.Join(t.TempDir(), "missing"), "x", "x.yaml", time.Now()); err == nil {
		t.Error("a missing --results directory was accepted")
	}
}

func TestMetricsKeysPairMatchesAndOwnerKeyStaysOut(t *testing.T) {
	_, ownerPriv, _ := ed25519.GenerateKey(rand.Reader)
	pub, priv, err := box.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "settings.yaml")
	s := &ownersettings.Settings{
		NetworkID:                   "n",
		OwnerPrivateKey:             base64.StdEncoding.EncodeToString(ownerPriv),
		MetricsEncryptionPrivateKey: base64.StdEncoding.EncodeToString(priv[:]),
	}
	if err := s.Save(path); err != nil {
		t.Fatal(err)
	}
	gotPub, gotPriv, err := metricsKeys(path)
	if err != nil {
		t.Fatal(err)
	}
	if gotPub != base64.StdEncoding.EncodeToString(pub[:]) || gotPriv != s.MetricsEncryptionPrivateKey {
		t.Error("metrics key pair does not match the owner's metrics key")
	}
	if gotPub == s.OwnerPrivateKey || gotPriv == s.OwnerPrivateKey {
		t.Error("owner key leaked into the Chronicle keys")
	}
}

// The scenario's metrics interval reaches Primogenitor as a flag.
func TestStartPrimogenitorPassesMetricsInterval(t *testing.T) {
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args")
	script := filepath.Join(dir, "primogenitor")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho \"$@\" > "+argsFile+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		network, want string
		absent        bool
	}{
		{"network: {metrics_interval: 30s}\n", "--metrics-interval-seconds 30", false},
		{"", "--metrics-interval-seconds", true},
	} {
		sc, err := scenario.Parse(strings.NewReader(tc.network + testScenario))
		if err != nil {
			t.Fatal(err)
		}
		if err := startPrimogenitor(context.Background(), sc, machines.New(sc.Specs()), script, "node", "s.yaml", "host:1", 7000); err != nil {
			t.Fatal(err)
		}
		data, _ := os.ReadFile(argsFile)
		if has := strings.Contains(string(data), tc.want); has == tc.absent {
			t.Errorf("args %q: contains %q = %v", data, tc.want, has)
		}
	}
}
