// Package norn runs inside the node process as a goroutine and spawns new
// node processes on approved proposals. Without a biome it proposes on a
// timer; with a biome (Genesis.SpawnRules.biome_address) it stands in the
// biome's queue and installs the child on the machine the biome offers.
package norn

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"sporemachine/internal/dockerctl"
	"sporemachine/internal/nodefiles"
	"sporemachine/internal/spawnproto"
	"sporemachine/internal/sporepb"
)

// installer puts a node into a machine; *dockerctl.Client implements it.
type installer interface {
	InstallNode(ctx context.Context, machine, dir string, binary []byte, extra []dockerctl.File, args []string) error
}

// Graph is the part of the passive graph norn needs: the child's birth leaf
// goes in, the own leaf goes to the child as parent_leaf.pb.
type Graph interface {
	AddBirthLeaf(childID, address string, pub ed25519.PublicKey) bool
	OwnLeaf() *sporepb.Leaf
}

type Norn struct {
	genesis     *sporepb.Genesis
	ownIdentity string
	graph       Graph
	proposals   chan<- spawnproto.SpawnProposal
	completions chan<- spawnproto.SpawnCompleted
	signals     <-chan spawnproto.SpawnSignal
	nodeBinary  string
	hostname    string // name of this norn's machine; empty = os.Hostname()
	workDir     string // PROCESS mode: children go to <workDir>/spore/<UUID>; empty = current directory

	docker installer // created on first Docker install when nil
}

func New(genesis *sporepb.Genesis, ownIdentity string, graph Graph, proposals chan<- spawnproto.SpawnProposal, completions chan<- spawnproto.SpawnCompleted, signals <-chan spawnproto.SpawnSignal) *Norn {
	nodeBinary, err := os.Executable()
	if err != nil {
		nodeBinary = os.Args[0]
	}
	return &Norn{genesis: genesis, ownIdentity: ownIdentity, graph: graph, proposals: proposals, completions: completions, signals: signals, nodeBinary: nodeBinary}
}

// childFiles creates the child's Ed25519 key pair, puts its unsigned birth
// leaf (version 0) into the own graph and returns node.key and
// parent_leaf.pb. The private key is not kept anywhere after this.
func (n *Norn) childFiles(childID, address string) ([]nodefiles.File, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("norn: generate child key: %w", err)
	}
	n.graph.AddBirthLeaf(childID, address, pub)
	return nodefiles.ForChild(priv, n.graph.OwnLeaf())
}

// childArgs are the flags every child gets; key and parent leaf come as files.
func (n *Norn) childArgs(candidateID string) ([]string, error) {
	genesisBytes, err := proto.Marshal(n.genesis)
	if err != nil {
		return nil, err
	}
	return []string{
		"--genesis-b64=" + base64.StdEncoding.EncodeToString(genesisBytes),
		"--identity=" + candidateID,
		"--parent-id=" + n.ownIdentity,
	}, nil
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
// node has said "pause" (no free active slot). Growth is not bounded by
// anything else, so this mode is only for short manual checks.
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

	address, err := n.spawn(candidateID)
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

// spawn launches a new OS process for the candidate in its own directory
// <workDir>/spore/<UUID> with node.key and parent_leaf.pb, and returns its
// address. Only PROCESS mode starts a process here; DOCKER installs happen in
// installOnMachine, because they need a machine that the biome offers.
func (n *Norn) spawn(candidateID string) (string, error) {
	mode := n.genesis.GetSpawnRules().GetSpawnMode()
	if mode != sporepb.SpawnMode_PROCESS {
		return "", errUnsupportedSpawnMode(mode)
	}

	// Pick the child's port ourselves, before exec, so its address is known
	// up front and goes into its birth leaf.
	port, err := freePort()
	if err != nil {
		return "", fmt.Errorf("norn: find free port: %w", err)
	}
	address := fmt.Sprintf("127.0.0.1:%d", port)

	files, err := n.childFiles(candidateID, address)
	if err != nil {
		return "", err
	}
	dir := filepath.Join(n.workDir, "spore", candidateID)
	if err := nodefiles.WriteDir(dir, files); err != nil {
		return "", fmt.Errorf("norn: write child files: %w", err)
	}
	args, err := n.childArgs(candidateID)
	if err != nil {
		return "", err
	}
	args = append(args, "--host=127.0.0.1", "--port="+strconv.Itoa(port))
	// The child runs in its own directory, so a relative binary path must be
	// made absolute; a bare name is still looked up in PATH.
	binary := n.nodeBinary
	if strings.ContainsRune(binary, filepath.Separator) && !filepath.IsAbs(binary) {
		if binary, err = filepath.Abs(binary); err != nil {
			return "", err
		}
	}
	cmd := exec.Command(binary, args...)
	cmd.Dir = dir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return "", err
	}
	return address, nil
}

// installOnMachine installs the child into a clean directory named after its
// UUID inside the machine's container, through the Docker Engine: binary,
// node.key and parent_leaf.pb in one tar. The child listens on all
// interfaces of its machine and advertises machine:port, so neighbours in
// another Docker network can still reach it by name.
func (n *Norn) installOnMachine(ctx context.Context, machine, address, candidateID string, files []nodefiles.File) error {
	_, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("norn: bad child address %q: %w", address, err)
	}
	binary, err := os.ReadFile(n.nodeBinary)
	if err != nil {
		return fmt.Errorf("norn: read node binary: %w", err)
	}
	args, err := n.childArgs(candidateID)
	if err != nil {
		return err
	}
	args = append(args, "--host=0.0.0.0", "--port="+portStr, "--advertise-address="+address)
	ctx, cancel := context.WithTimeout(ctx, installTimeout)
	defer cancel()
	if n.docker == nil {
		cli, err := dockerctl.New()
		if err != nil {
			return err
		}
		n.docker = cli
	}
	extra := make([]dockerctl.File, len(files))
	for i, f := range files {
		extra[i] = dockerctl.File{Name: f.Name, Mode: f.Mode, Data: f.Data}
	}
	return n.docker.InstallNode(ctx, machine, "/opt/spore/"+candidateID, binary, extra, args)
}

// installTimeout bounds one Docker install, so a hung Docker call cannot
// freeze norn's stream handling.
const installTimeout = 2 * time.Minute

// freePort briefly binds :0 to let the OS assign a port, then releases it.
// Small race between release and the child's own bind; accepted risk.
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
