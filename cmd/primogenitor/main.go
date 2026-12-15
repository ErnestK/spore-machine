// Command primogenitor is the owner's one-shot CLI entry point into the
// network: launch the first node, submit a file or command, or terminate the
// network. No persistent loop — one action per invocation.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/google/uuid"
	"golang.org/x/crypto/curve25519"
	"google.golang.org/protobuf/proto"

	"sporemachine/internal/cryptoutil"
	"sporemachine/internal/dockerctl"
	"sporemachine/internal/nodefiles"
	"sporemachine/internal/ownersettings"
	"sporemachine/internal/rpcclient"
	"sporemachine/internal/sporepb"
)

const rpcTimeout = 5 * time.Second

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: primogenitor <start|submit-file|submit-command|terminate> [flags]")
	}
	cmd, args := os.Args[1], os.Args[2:]

	switch cmd {
	case "start":
		runStart(args)
	case "submit-file":
		runSubmitFile(args)
	case "submit-command":
		runSubmitCommand(args)
	case "terminate":
		runTerminate(args)
	default:
		log.Fatalf("primogenitor: unknown subcommand %q", cmd)
	}
}

func runStart(args []string) {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	settingsPath := fs.String("settings", "primogenitor-settings.yaml", "settings file path")
	nodeBinary := fs.String("node-binary", "", "path to the node binary (required)")
	host := fs.String("host", "127.0.0.1", "host the first node listens on")
	port := fs.Int("port", 17000, "port the first node listens on (fixed, so the address is known up front)")
	spawnIntervalSeconds := fs.Int("spawn-interval-seconds", 600, "Genesis.SpawnRules.spawn_interval_seconds (only without a biome; growth then has no limit, so keep it to short manual checks)")
	activeListSize := fs.Int("active-list-size", 5, "Genesis.SpawnRules.active_list_size")
	activeThresholdPercent := fs.Int("active-threshold-percent", 60, "Genesis.SpawnRules.active_threshold_percent: \"at risk\" threshold in % of active_list_size")
	spawnModeName := fs.String("spawn-mode", "process", "how norn creates nodes: process or docker")
	machine := fs.String("machine", "", "docker mode: name of the machine (container) to install the first node into")
	metricsIntervalSeconds := fs.Int("metrics-interval-seconds", 0, "Genesis.metrics_interval_seconds: how often a node packs a metrics snapshot, 0 = 180")
	biomeAddress := fs.String("biome-address", "", "Genesis.SpawnRules.biome_address: host:port of sporebiome's Spawn service; empty = no biome")
	fs.Parse(args)

	if *nodeBinary == "" {
		log.Fatal("primogenitor: --node-binary is required")
	}
	var spawnMode sporepb.SpawnMode
	switch *spawnModeName {
	case "process":
		spawnMode = sporepb.SpawnMode_PROCESS
	case "docker":
		spawnMode = sporepb.SpawnMode_DOCKER
		if *machine == "" {
			log.Fatal("primogenitor: --machine is required with --spawn-mode=docker")
		}
	default:
		log.Fatalf("primogenitor: unknown --spawn-mode %q (want process or docker)", *spawnModeName)
	}
	s := loadSettingsFromPath(*settingsPath)

	ownerPriv, err := s.OwnerKeyPair()
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}
	metricsPriv, err := s.MetricsPrivateKey()
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}
	var metricsPub [32]byte
	curve25519.ScalarBaseMult(&metricsPub, &metricsPriv)

	genesis := &sporepb.Genesis{
		NetworkId:                  s.NetworkID,
		OwnerPublicKey:             ownerPriv.Public().(ed25519.PublicKey),
		MetricsEncryptionPublicKey: metricsPub[:],
		SpawnRules: &sporepb.SpawnRules{
			SpawnIntervalSeconds:   int32(*spawnIntervalSeconds),
			SpawnMode:              spawnMode,
			ActiveListSize:         int32(*activeListSize),
			ActiveThresholdPercent: int32(*activeThresholdPercent),
			BiomeAddress:           *biomeAddress,
		},
		MetricsIntervalSeconds: int32(*metricsIntervalSeconds),
	}
	genesisBytes, err := proto.Marshal(genesis)
	if err != nil {
		log.Fatalf("primogenitor: marshal genesis: %v", err)
	}
	genesisB64 := base64.StdEncoding.EncodeToString(genesisBytes)

	// The first node's UUID and Ed25519 key pair come from Primogenitor,
	// since it has no parent norn to make them. The key goes as node.key next to the binary; there is
	// no parent_leaf.pb: its graph starts with its own leaf.
	nodeID := uuid.NewString()
	_, nodePriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		log.Fatalf("primogenitor: generate node key: %v", err)
	}
	files, err := nodefiles.ForChild(nodePriv, nil)
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}

	if spawnMode == sporepb.SpawnMode_DOCKER {
		startInMachine(genesisB64, nodeID, files, *machine, *nodeBinary, *port, s, *settingsPath)
		return
	}

	dir := filepath.Join("spore", nodeID)
	if err := nodefiles.WriteDir(dir, files); err != nil {
		log.Fatalf("primogenitor: write node files: %v", err)
	}
	binary, err := filepath.Abs(*nodeBinary)
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}
	nodeCmd := exec.Command(binary,
		"--genesis-b64="+genesisB64,
		"--identity="+nodeID,
		"--host="+*host,
		"--port="+strconv.Itoa(*port),
	)
	nodeCmd.Dir = dir
	nodeCmd.Stdout = os.Stdout
	nodeCmd.Stderr = os.Stderr
	if err := nodeCmd.Start(); err != nil {
		log.Fatalf("primogenitor: launch node: %v", err)
	}

	s.NodeAddress = fmt.Sprintf("%s:%d", *host, *port)
	if err := s.Save(*settingsPath); err != nil {
		log.Fatalf("primogenitor: save settings: %v", err)
	}
	fmt.Printf("first node started (pid=%d), node_address=%s written to %s\n", nodeCmd.Process.Pid, s.NodeAddress, *settingsPath)
}

// startInMachine installs the first node into the container of the given
// machine through the Docker Engine. The node listens on all interfaces and
// advertises machine:port, the name other containers resolve.
func startInMachine(genesisB64, nodeID string, files []nodefiles.File, machine, nodeBinary string, port int, s *ownersettings.Settings, settingsPath string) {
	binary, err := os.ReadFile(nodeBinary)
	if err != nil {
		log.Fatalf("primogenitor: read node binary: %v", err)
	}
	docker, err := dockerctl.New()
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}
	defer docker.Close()

	address := fmt.Sprintf("%s:%d", machine, port)
	nodeArgs := []string{
		"--genesis-b64=" + genesisB64,
		"--identity=" + nodeID,
		"--host=0.0.0.0",
		"--port=" + strconv.Itoa(port),
		"--advertise-address=" + address,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	extra := make([]dockerctl.File, len(files))
	for i, f := range files {
		extra[i] = dockerctl.File{Name: f.Name, Mode: f.Mode, Data: f.Data}
	}
	if err := docker.InstallNode(ctx, machine, "/opt/spore/genesis", binary, extra, nodeArgs); err != nil {
		log.Fatalf("primogenitor: install first node into %s: %v", machine, err)
	}

	s.NodeAddress = address
	if err := s.Save(settingsPath); err != nil {
		log.Fatalf("primogenitor: save settings: %v", err)
	}
	fmt.Printf("first node installed into machine %s, node_address=%s written to %s\n", machine, address, settingsPath)
}

func runSubmitFile(args []string) {
	fs := flag.NewFlagSet("submit-file", flag.ExitOnError)
	settingsPath := fs.String("settings", "primogenitor-settings.yaml", "settings file path")
	fs.Parse(args)
	if fs.NArg() != 1 {
		log.Fatal("usage: primogenitor submit-file [--settings path] <file>")
	}

	s := loadSettingsFromPath(*settingsPath)
	ownerPriv, err := s.OwnerKeyPair()
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}
	content, err := os.ReadFile(fs.Arg(0))
	if err != nil {
		log.Fatalf("primogenitor: read file: %v", err)
	}

	ack := submitData(s.NodeAddress, sporepb.DataType_FILE, content, ownerPriv)
	fmt.Printf("accepted=%v object_id=%x\n", ack.GetAccepted(), ack.GetObjectId())
}

func runSubmitCommand(args []string) {
	fs := flag.NewFlagSet("submit-command", flag.ExitOnError)
	settingsPath := fs.String("settings", "primogenitor-settings.yaml", "settings file path")
	fs.Parse(args)
	if fs.NArg() != 1 {
		log.Fatal(`usage: primogenitor submit-command [--settings path] "<bash command>"`)
	}

	s := loadSettingsFromPath(*settingsPath)
	ownerPriv, err := s.OwnerKeyPair()
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}
	cmdBytes, err := proto.Marshal(&sporepb.Command{BashCommand: fs.Arg(0)})
	if err != nil {
		log.Fatalf("primogenitor: marshal command: %v", err)
	}

	ack := submitData(s.NodeAddress, sporepb.DataType_COMMAND, cmdBytes, ownerPriv)
	fmt.Printf("accepted=%v object_id=%x\n", ack.GetAccepted(), ack.GetObjectId())
}

func submitData(nodeAddress string, dataType sporepb.DataType, content []byte, ownerPriv ed25519.PrivateKey) *sporepb.SubmitAck {
	sig := cryptoutil.Sign(ownerPriv, content)
	client, conn, err := rpcclient.Dial(nodeAddress)
	if err != nil {
		log.Fatalf("primogenitor: dial %s: %v", nodeAddress, err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	ack, err := client.SubmitData(ctx, &sporepb.SubmitDataRequest{Type: dataType, Content: content, Signature: sig})
	if err != nil {
		log.Fatalf("primogenitor: submit: %v", err)
	}
	return ack
}

func runTerminate(args []string) {
	fs := flag.NewFlagSet("terminate", flag.ExitOnError)
	settingsPath := fs.String("settings", "primogenitor-settings.yaml", "settings file path")
	fs.Parse(args)

	s := loadSettingsFromPath(*settingsPath)
	ownerPriv, err := s.OwnerKeyPair()
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}

	msg := []byte(s.NetworkID + "TERMINATE")
	sig := cryptoutil.Sign(ownerPriv, msg)

	client, conn, err := rpcclient.Dial(s.NodeAddress)
	if err != nil {
		log.Fatalf("primogenitor: dial %s: %v", s.NodeAddress, err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	ack, err := client.SubmitTerminate(ctx, &sporepb.TerminateRequest{Signature: sig})
	if err != nil {
		log.Fatalf("primogenitor: terminate: %v", err)
	}
	fmt.Printf("received=%v\n", ack.GetReceived())
}

func loadSettingsFromPath(path string) *ownersettings.Settings {
	s, err := ownersettings.Load(path)
	if err != nil {
		log.Fatalf("primogenitor: %v", err)
	}
	return s
}
