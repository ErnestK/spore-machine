// Command sporebiome is a test tool: it creates the machines (Docker
// containers) of one scenario, starts the first node through Primogenitor,
// and then lives by the scenario until its duration ends or the owner stops
// it with a signal. Every run ends with a Chronicle collection whose files go
// into experiments/. See structure/d2/5.1_sporebiome.md.
package main

import (
	"context"
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"golang.org/x/crypto/curve25519"

	"sporemachine/internal/dockerctl"
	"sporemachine/internal/ownersettings"
	"sporemachine/internal/sporebiome/collect"
	"sporemachine/internal/sporebiome/machines"
	"sporemachine/internal/sporebiome/scenario"
	"sporemachine/internal/sporebiome/scheduler"
	"sporemachine/internal/sporebiome/spawnrpc"
)

const commonNet = "sporebiome-common"

// dockerAPI is what building and tearing down the world needs from Docker;
// *dockerctl.Client satisfies it, tests pass a fake.
type dockerAPI interface {
	CreateNetwork(ctx context.Context, name string) error
	RemoveNetwork(ctx context.Context, name string) error
	CreateMachine(ctx context.Context, spec dockerctl.MachineSpec) error
	RemoveMachine(ctx context.Context, name string) error
	StopMachine(ctx context.Context, name string) error
	Connect(ctx context.Context, network, machine string) error
}

func zoneNet(zone string) string { return "sporebiome-zone-" + zone }

func main() {
	scenarioPath := flag.String("scenario", "", "scenario file (YAML), one per launch (required)")
	listen := flag.String("listen", "0.0.0.0:7777", "address the Spawn service listens on")
	biomeAddress := flag.String("biome-address", "", "host:port norns inside the machines use to reach the Spawn service, e.g. host.docker.internal:7777 (required)")
	primogenitor := flag.String("primogenitor", "", "path to the primogenitor binary (required)")
	nodeBinary := flag.String("node-binary", "", "path to the node binary built for the machines' OS and architecture (Linux) (required)")
	settings := flag.String("settings", "primogenitor-settings.yaml", "owner settings file for primogenitor")
	machineImage := flag.String("image", "alpine:3.20", "image of the machine containers")
	nodePort := flag.Int("node-port", 7000, "port every node listens on inside its machine")
	keep := flag.Bool("keep", false, "on exit keep the containers and networks for inspection instead of removing them")
	chronicleBinary := flag.String("chronicle-binary", "", "path to the chronicle binary built for the machines' OS and architecture (Linux) (required)")
	results := flag.String("results", "", "path to the experiments/ directory of the documentation project; the run's data go into a new directory there (required)")
	flag.Parse()

	if *scenarioPath == "" || *biomeAddress == "" || *primogenitor == "" || *nodeBinary == "" || *chronicleBinary == "" || *results == "" {
		log.Fatal("sporebiome: --scenario, --biome-address, --primogenitor, --node-binary, --chronicle-binary and --results are required")
	}

	// Ctrl+C works from the start, also while the machines are being created.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 1. Any error in the scenario stops the launch before anything is created.
	sc, err := scenario.Load(*scenarioPath)
	if err != nil {
		log.Fatalf("sporebiome: %v", err)
	}
	chronicleBin, err := os.ReadFile(*chronicleBinary)
	if err != nil {
		log.Fatalf("sporebiome: %v", err)
	}
	metricsPub, metricsPriv, err := metricsKeys(*settings)
	if err != nil {
		log.Fatalf("sporebiome: %v", err)
	}
	runDir, err := makeRunDir(*results, sc.Name, *scenarioPath, time.Now())
	if err != nil {
		log.Fatalf("sporebiome: %v", err)
	}
	log.Printf("sporebiome: run data: %s", runDir)

	// 2. Docker Engine.
	docker, err := dockerctl.New()
	if err != nil {
		log.Fatalf("sporebiome: %v", err)
	}
	defer docker.Close()
	setupCtx, cancelSetup := context.WithTimeout(ctx, 5*time.Minute)
	engine, err := docker.Engine(setupCtx)
	if err != nil {
		log.Fatalf("sporebiome: no access to Docker: %v", err)
	}
	log.Printf("sporebiome: scenario %q on Docker engine: %s", sc.Name, engine)
	if err := docker.EnsureImage(setupCtx, *machineImage); err != nil {
		log.Fatalf("sporebiome: %v", err)
	}

	list := machines.New(sc.Specs())
	var created world
	cleanup := func() { shutdownWorld(docker, &created, *keep) }

	// 3. Networks and machines.
	if err := buildWorld(setupCtx, docker, sc, *machineImage, &created); err != nil {
		log.Printf("sporebiome: %v", err)
		stop()
		cleanup()
		os.Exit(1)
	}
	cancelSetup()

	collector := &collect.Collector{
		Docker:            docker,
		Image:             *machineImage,
		Networks:          append([]string{commonNet}, zoneNets(sc)...),
		Binary:            chronicleBin,
		NodePort:          *nodePort,
		RunDir:            runDir,
		MetricsPublicKey:  metricsPub,
		MetricsPrivateKey: metricsPriv,
	}

	// The run's own context: it ends when duration is over or on a signal.
	// The final collection and the teardown come after it.
	runCtx, endRun := context.WithCancel(ctx)
	defer endRun()

	// 4. Spawn service for the norns.
	sched := scheduler.New(scheduler.Config{
		Scenario:  sc,
		Machines:  list,
		Docker:    docker,
		Collector: collector,
		NodePort:  *nodePort,
		CommonNet: commonNet,
	})
	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Printf("sporebiome: listen %s: %v", *listen, err)
		stop()
		cleanup()
		os.Exit(1)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := spawnrpc.Serve(runCtx, lis, sched); err != nil && runCtx.Err() == nil {
			log.Printf("sporebiome: spawn service stopped: %v", err)
			stop()
		}
	}()

	// 5. The first node, through Primogenitor, into the machine with first: true.
	if err := startPrimogenitor(ctx, sc, list, *primogenitor, *nodeBinary, *settings, *biomeAddress, *nodePort); err != nil {
		log.Printf("sporebiome: %v", err)
		stop()
		wg.Wait()
		cleanup()
		os.Exit(1)
	}

	// 6. The time of the scenario starts now. The run ends when duration is
	// over, or earlier on a signal; without duration only a signal ends it.
	if sc.Duration.D > 0 {
		log.Printf("sporebiome: running for %s; stop earlier with Ctrl+C", sc.Duration.D)
	} else {
		log.Printf("sporebiome: running; stop with Ctrl+C")
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		sched.Run(runCtx)
	}()
	log.Printf("sporebiome: %s, stopping", waitEnd(ctx, sc.Duration.D))
	stop() // a second Ctrl+C must not be swallowed while cleanup runs
	endRun()
	wg.Wait()
	sched.Wait()

	// 7. Heal any cut, the final collection, then remove the world.
	finalErr := finish(docker, list, collector, sched.CollectNodes(), &created, *keep)
	log.Printf("sporebiome: run data: %s", runDir)
	if finalErr != nil {
		os.Exit(1)
	}
}

// waitEnd blocks until the run is over: duration has passed, or ctx is done
// (a signal). Without duration only ctx ends it.
func waitEnd(ctx context.Context, duration time.Duration) string {
	var over <-chan time.Time
	if duration > 0 {
		t := time.NewTimer(duration)
		defer t.Stop()
		over = t.C
	}
	select {
	case <-ctx.Done():
		return "signal"
	case <-over:
		return "duration is over"
	}
}

// finalCollector runs the final Chronicle collection; *collect.Collector.
type finalCollector interface {
	Collect(ctx context.Context, label string, nodes []string) error
}

// finish heals any cut, makes the final collection while the network still
// lives, then removes the world. A failed final collection removes the world
// even with keep, and is returned so the biome exits non-zero.
func finish(docker dockerAPI, list *machines.List, c finalCollector, nodes []string, w *world, keep bool) error {
	healCuts(docker, list)
	log.Printf("sporebiome: final Chronicle collection")
	err := c.Collect(context.Background(), "final", nodes)
	if err != nil {
		log.Printf("sporebiome: %v", err)
		keep = false
	}
	shutdownWorld(docker, w, keep)
	return err
}

func zoneNets(sc *scenario.Scenario) []string {
	var out []string
	for _, zone := range sc.Zones() {
		out = append(out, zoneNet(zone))
	}
	return out
}

// metricsKeys reads the metrics encryption private key from the owner's
// settings and returns the key pair in base64 for chronicle-settings.yaml.
func metricsKeys(path string) (pub, priv string, err error) {
	s, err := ownersettings.Load(path)
	if err != nil {
		return "", "", err
	}
	key, err := s.MetricsPrivateKey()
	if err != nil {
		return "", "", err
	}
	var pubKey [32]byte
	curve25519.ScalarBaseMult(&pubKey, &key)
	return base64.StdEncoding.EncodeToString(pubKey[:]), base64.StdEncoding.EncodeToString(key[:]), nil
}

// makeRunDir creates experiments/<start UTC>_<scenario>/ and copies the
// scenario file into it. An existing directory is an error: the experiments
// log is never overwritten.
func makeRunDir(results, name, scenarioPath string, start time.Time) (string, error) {
	dir := filepath.Join(results, start.UTC().Format("2006-01-02T150405Z")+"_"+name)
	if err := os.Mkdir(dir, 0o755); err != nil {
		return "", fmt.Errorf("run directory: %w", err)
	}
	data, err := os.ReadFile(scenarioPath)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, filepath.Base(scenarioPath)), data, 0o644); err != nil {
		return "", err
	}
	return dir, nil
}

// healCuts reconnects every machine that is not stopped to the common
// network; "already connected" is expected and ignored.
func healCuts(docker dockerAPI, list *machines.List) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, m := range list.All() {
		if !m.Stopped {
			_ = docker.Connect(ctx, commonNet, m.Name)
		}
	}
}

// world is what this run created in Docker; cleanup touches nothing else, so
// an unrelated container or network with the same name is never removed.
type world struct {
	containers []string
	networks   []string
}

func buildWorld(ctx context.Context, docker dockerAPI, sc *scenario.Scenario, image string, w *world) error {
	if err := docker.CreateNetwork(ctx, commonNet); err != nil {
		if !cerrdefs.IsConflict(err) {
			w.networks = append(w.networks, commonNet)
		}
		return err
	}
	w.networks = append(w.networks, commonNet)
	for _, zone := range sc.Zones() {
		if err := docker.CreateNetwork(ctx, zoneNet(zone)); err != nil {
			if !cerrdefs.IsConflict(err) {
				w.networks = append(w.networks, zoneNet(zone))
			}
			return err
		}
		w.networks = append(w.networks, zoneNet(zone))
	}
	for _, m := range sc.Specs() {
		lim := scenario.ClassLimits(m.Class)
		err := docker.CreateMachine(ctx, dockerctl.MachineSpec{
			Name:        m.Name,
			Image:       image,
			CPUs:        lim.CPUs,
			MemoryBytes: lim.MemoryBytes,
			Networks:    []string{commonNet, zoneNet(m.Zone)},
			MountSocket: true,
		})
		if err != nil {
			// "Name in use" means the container is somebody else's: never touch
			// it. Any other failure may have left a half-created one of ours.
			if !cerrdefs.IsConflict(err) {
				w.containers = append(w.containers, m.Name)
			}
			return err
		}
		w.containers = append(w.containers, m.Name)
	}
	log.Printf("sporebiome: created %d machines in %d zones", len(sc.Specs()), len(sc.Zones()))
	return nil
}

func startPrimogenitor(ctx context.Context, sc *scenario.Scenario, list *machines.List, primogenitor, nodeBinary, settings, biomeAddress string, nodePort int) error {
	var first string
	for _, m := range list.All() {
		if m.First {
			first = m.Name
		}
	}
	args := []string{"start",
		"--settings", settings,
		"--node-binary", nodeBinary,
		"--spawn-mode", "docker",
		"--machine", first,
		"--port", strconv.Itoa(nodePort),
		"--biome-address", biomeAddress,
	}
	n := sc.Network
	if n.MaxChildrenPerNode > 0 {
		args = append(args, "--max-children-per-node", strconv.Itoa(n.MaxChildrenPerNode))
	}
	if n.ActiveListSize > 0 {
		args = append(args, "--active-list-size", strconv.Itoa(n.ActiveListSize))
	}
	if n.MaxGenerationDepth > 0 {
		args = append(args, "--max-generation-depth", strconv.Itoa(n.MaxGenerationDepth))
	}
	if n.MetricsInterval.D > 0 {
		args = append(args, "--metrics-interval-seconds", strconv.Itoa(int(n.MetricsInterval.D/time.Second)))
	}
	cmd := exec.CommandContext(ctx, primogenitor, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return err
	}
	return nil
}

// shutdownWorld stops the machines this run created and removes them and the
// networks (unless keep is set). With keep the common network is reconnected
// first, so what stays for inspection is not left cut. Each step has its own
// time budget, because the run's context is already cancelled.
func shutdownWorld(docker dockerAPI, w *world, keep bool) {
	step := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.Background(), time.Minute)
	}
	if keep {
		ctx, cancel := step()
		for _, name := range w.containers {
			// "Already connected" is expected and ignored.
			_ = docker.Connect(ctx, commonNet, name)
		}
		cancel()
	}
	for _, name := range w.containers {
		ctx, cancel := step()
		if keep {
			_ = docker.StopMachine(ctx, name)
		} else if err := docker.RemoveMachine(ctx, name); err != nil {
			log.Printf("sporebiome: %v", err)
		}
		cancel()
	}
	if keep {
		log.Printf("sporebiome: machines stopped and kept (--keep); remove them and the %s* networks by hand", "sporebiome-")
		return
	}
	for i := len(w.networks) - 1; i >= 0; i-- {
		ctx, cancel := step()
		if err := docker.RemoveNetwork(ctx, w.networks[i]); err != nil {
			log.Printf("sporebiome: %v", err)
		}
		cancel()
	}
}
