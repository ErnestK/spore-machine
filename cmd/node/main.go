// Command node runs a single node. Genesis, identity and parent id arrive via
// flags (from Primogenitor or from a parent's norn); the private key and the
// parent's leaf arrive as files in the working directory, node.key and
// parent_leaf.pb, so the private key never appears in a process list.
// Without node.key the node does not start.
package main

import (
	"encoding/base64"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/node"
	"sporemachine/internal/nodefiles"
	"sporemachine/internal/sporepb"
)

func main() {
	genesisB64 := flag.String("genesis-b64", "", "base64-encoded serialized Genesis (required)")
	identity := flag.String("identity", "", "node UUID from the parent's norn or Primogenitor (required)")
	parentID := flag.String("parent-id", "", "parent's identity; empty for a node started directly by Primogenitor")
	host := flag.String("host", "127.0.0.1", "gRPC listen host")
	port := flag.Int("port", 0, "port; 0 picks a free one")
	advertise := flag.String("advertise-address", "", "address other nodes use to reach this node (machine name and port in Docker); empty = the listen address")
	dbPath := flag.String("db", "", "bbolt file path; defaults to sporemachine-<identity>.db")
	flag.Parse()

	if *genesisB64 == "" {
		log.Fatal("node: --genesis-b64 is required")
	}
	genesisBytes, err := base64.StdEncoding.DecodeString(*genesisB64)
	if err != nil {
		log.Fatalf("node: decode --genesis-b64: %v", err)
	}
	genesis := &sporepb.Genesis{}
	if err := proto.Unmarshal(genesisBytes, genesis); err != nil {
		log.Fatalf("node: unmarshal Genesis: %v", err)
	}

	if *identity == "" {
		log.Fatal("node: --identity is required")
	}
	privateKey, err := nodefiles.ReadKey(".")
	if err != nil {
		log.Fatalf("node: %v", err)
	}
	parentLeaf, err := nodefiles.ReadParentLeaf(".")
	if err != nil {
		log.Fatalf("node: %v", err)
	}

	path := *dbPath
	if path == "" {
		path = "sporemachine-" + *identity + ".db"
	}

	cfg := node.Config{
		Genesis:    genesis,
		Identity:   *identity,
		ParentID:   *parentID,
		PrivateKey: privateKey,
		ParentLeaf: parentLeaf,
		Host:       *host,
		Port:       *port,
		Advertise:  *advertise,
		DBPath:     path,
	}

	n, err := node.New(cfg, time.Now().UTC().Format(time.RFC3339))
	if err != nil {
		log.Fatalf("node: %v", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		n.Shutdown()
	}()

	if err := n.Run(); err != nil {
		log.Printf("node: stopped: %v", err)
	}
}
