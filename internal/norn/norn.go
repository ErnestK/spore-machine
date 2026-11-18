// Package norn runs inside the node process as a goroutine and spawns new
// node processes on approved proposals. Without a biome it proposes on a
// timer; with a biome (Genesis.SpawnRules.biome_address) it stands in the
// biome's queue and installs the child on the machine the biome offers.
package norn

import (
	"context"
	"encoding/base64"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"sporemachine/internal/dockerctl"
	"sporemachine/internal/spawnproto"
	"sporemachine/internal/sporepb"
)

// installer puts a node into a machine; *dockerctl.Client implements it.
type installer interface {
	InstallNode(ctx context.Context, machine, dir string, binary []byte, args []string) error
}

type Norn struct {
	genesis       *sporepb.Genesis
	ownGeneration int32
	ownIdentity   string
	proposals     chan<- spawnproto.SpawnProposal
	completions   chan<- spawnproto.SpawnCompleted
	signals       <-chan spawnproto.SpawnSignal
	nodeBinary    string
	hostname      string // name of this norn's machine; empty = os.Hostname()

	docker installer // created on first Docker install when nil
}

func New(genesis *sporepb.Genesis, ownGeneration int32, ownIdentity string, proposals chan<- spawnproto.SpawnProposal, completions chan<- spawnproto.SpawnCompleted, signals <-chan spawnproto.SpawnSignal) *Norn {
	nodeBinary, err := os.Executable()
	if err != nil {
		nodeBinary = os.Args[0]
	}
	return &Norn{genesis: genesis, ownGeneration: ownGeneration, ownIdentity: ownIdentity, proposals: proposals, completions: completions, signals: signals, nodeBinary: nodeBinary}
}

// spawnInterval resolves how often to propose a candidate; falls back to a
// 10-minute default when Genesis leaves it unset (<=0).
func spawnInterval(genesis *sporepb.Genesis) time.Duration {
	interval := time.Duration(genesis.GetSpawnRules().GetSpawnIntervalSeconds()) * time.Second
	if interval <= 0 {
		interval = 10 * time.Minute
	}
	return interval
}

func (n *Norn) Run(ctx context.Context) {
	if addr := n.genesis.GetSpawnRules().GetBiomeAddress(); addr != "" {
		n.runBiome(ctx, addr)
		return
	}
	n.runTimer(ctx)
}

// runTimer is the mode without a biome: propose on a timer, but not while the
// node has said "pause" (it already has N living children).
func (n *Norn) runTimer(ctx context.Context) {
	ticker := time.NewTicker(spawnInterval(n.genesis))
	defer ticker.Stop()
	paused := false
	for {
		select {
		case <-ctx.Done():
			return
		case sig := <-n.signals:
			paused = sig == spawnproto.SignalPause
		case <-ticker.C:
			if !paused {
				n.propose(ctx)
			}
		}
	}
}

func (n *Norn) propose(ctx context.Context) {
	candidateID := uuid.NewString()
	decision, ok := n.askNode(ctx, candidateID, time.Time{})
	if !ok || !decision.Agree {
		return
	}

	generation := n.ownGeneration + 1
	address, err := n.spawn(candidateID, generation, decision.SeedContacts)
	if err != nil {
		log.Printf("norn: spawn failed for candidate %s: %v", candidateID, err)
		return
	}
	n.complete(ctx, candidateID, address)
}

// askNode sends the proposal to node-spawn-control and waits for the answer.
// A zero deadline means no deadline. It reports false when the context ended
// or the deadline passed before an answer arrived.
func (n *Norn) askNode(ctx context.Context, candidateID string, deadline time.Time) (spawnproto.SpawnDecision, bool) {
	reply := make(chan spawnproto.SpawnDecision, 1)

	var expired <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		expired = timer.C
	}

	select {
	case n.proposals <- spawnproto.SpawnProposal{CandidateID: candidateID, Reply: reply}:
	case <-expired:
		return spawnproto.SpawnDecision{}, false
	case <-ctx.Done():
		return spawnproto.SpawnDecision{}, false
	}

	select {
	case d := <-reply:
		return d, true
	case <-expired:
		return spawnproto.SpawnDecision{}, false
	case <-ctx.Done():
		return spawnproto.SpawnDecision{}, false
	}
}

func (n *Norn) complete(ctx context.Context, candidateID, address string) {
	select {
	case n.completions <- spawnproto.SpawnCompleted{CandidateID: candidateID, Address: address}:
	case <-ctx.Done():
	}
}

// spawn launches a new OS process for the candidate and returns its address.
// Only PROCESS mode starts a process here; DOCKER installs happen in
// installOnMachine, because they need a machine that the biome offers.
func (n *Norn) spawn(candidateID string, generation int32, seedContacts []string) (string, error) {
	mode := n.genesis.GetSpawnRules().GetSpawnMode()
	if mode != sporepb.SpawnMode_PROCESS {
		return "", errUnsupportedSpawnMode(mode)
	}

	// Pick the child's port ourselves, before exec, so we know its address
	// up front instead of waiting for it to announce itself over SWIM.
	port, err := freePort()
	if err != nil {
		return "", fmt.Errorf("norn: find free port: %w", err)
	}
	address := fmt.Sprintf("127.0.0.1:%d", port)

	genesisBytes, err := proto.Marshal(n.genesis)
	if err != nil {
		return "", err
	}
	genesisB64 := base64.StdEncoding.EncodeToString(genesisBytes)

	args := []string{
		"--genesis-b64=" + genesisB64,
		"--identity=" + candidateID,
		"--parent-id=" + n.ownIdentity,
		"--generation=" + strconv.Itoa(int(generation)),
		"--seed-contacts=" + strings.Join(seedContacts, ","),
		"--host=127.0.0.1",
		"--port=" + strconv.Itoa(port),
	}
	cmd := exec.Command(n.nodeBinary, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return "", err
	}
	return address, nil
}

// installOnMachine installs the child into a clean directory named after its
// UUID inside the machine's container, through the Docker Engine. The child
// listens on all interfaces of its machine and advertises machine:port, so
// neighbours in another Docker network can still reach it by name.
func (n *Norn) installOnMachine(ctx context.Context, machine, address, candidateID string, generation int32, seedContacts []string) error {
	_, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("norn: bad child address %q: %w", address, err)
	}
	genesisBytes, err := proto.Marshal(n.genesis)
	if err != nil {
		return err
	}
	binary, err := os.ReadFile(n.nodeBinary)
	if err != nil {
		return fmt.Errorf("norn: read node binary: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, installTimeout)
	defer cancel()
	if n.docker == nil {
		cli, err := dockerctl.New()
		if err != nil {
			return err
		}
		n.docker = cli
	}
	args := []string{
		"--genesis-b64=" + base64.StdEncoding.EncodeToString(genesisBytes),
		"--identity=" + candidateID,
		"--parent-id=" + n.ownIdentity,
		"--generation=" + strconv.Itoa(int(generation)),
		"--seed-contacts=" + strings.Join(seedContacts, ","),
		"--host=0.0.0.0",
		"--port=" + portStr,
		"--advertise-address=" + address,
	}
	return n.docker.InstallNode(ctx, machine, "/opt/spore/"+candidateID, binary, args)
}

// installTimeout bounds one Docker install, so a hung Docker call cannot
// freeze norn's stream handling.
const installTimeout = 2 * time.Minute

// freePort briefly binds :0 to let the OS assign a port, then releases it.
// Small race between release and the child's own bind; accepted for v0.
// A package var (not a plain func) so tests can force a failure.
var freePort = func() (int, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer lis.Close()
	return lis.Addr().(*net.TCPAddr).Port, nil
}

type errUnsupportedSpawnMode sporepb.SpawnMode

func (e errUnsupportedSpawnMode) Error() string {
	return "norn: spawn mode " + sporepb.SpawnMode(e).String() + " not supported here"
}
