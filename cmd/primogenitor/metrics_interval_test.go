package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/nacl/box"
	"google.golang.org/protobuf/proto"

	"sporemachine/internal/ownersettings"
	"sporemachine/internal/sporepb"
)

// startProcess starts primogenitor in process mode with a fake node binary
// that writes its arguments to a file; it returns primogenitor's working
// directory and the node's arguments, one per element.
func startProcess(t *testing.T, extra ...string) (string, []string) {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "primogenitor")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	argsFile := filepath.Join(dir, "args")
	node := filepath.Join(dir, "node")
	if err := os.WriteFile(node, []byte("#!/bin/sh\nfor a in \"$@\"; do echo \"$a\"; done > "+argsFile+".tmp\nmv "+argsFile+".tmp "+argsFile+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	_, ownerPriv, _ := ed25519.GenerateKey(rand.Reader)
	_, metricsPriv, _ := box.GenerateKey(rand.Reader)
	settings := filepath.Join(dir, "settings.yaml")
	s := &ownersettings.Settings{
		NetworkID:                   "n",
		OwnerPrivateKey:             base64.StdEncoding.EncodeToString(ownerPriv),
		MetricsEncryptionPrivateKey: base64.StdEncoding.EncodeToString(metricsPriv[:]),
	}
	if err := s.Save(settings); err != nil {
		t.Fatal(err)
	}
	args := append([]string{"start", "--settings", settings, "--node-binary", node, "--port", "1"}, extra...)
	cmd := exec.Command(bin, args...)
	cmd.Dir = dir // start writes spore/<uuid>/node.key relative to its working directory
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("primogenitor start: %v\n%s", err, out)
	}
	var data []byte
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if data, _ = os.ReadFile(argsFile); len(data) > 0 {
			break
		}
	}
	return dir, strings.Split(strings.TrimSpace(string(data)), "\n")
}

// genesisFrom decodes the Genesis primogenitor gave the node.
func genesisFrom(t *testing.T, extra ...string) *sporepb.Genesis {
	t.Helper()
	_, args := startProcess(t, extra...)
	for _, line := range args {
		if b64, ok := strings.CutPrefix(line, "--genesis-b64="); ok {
			raw, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				t.Fatal(err)
			}
			var g sporepb.Genesis
			if err := proto.Unmarshal(raw, &g); err != nil {
				t.Fatal(err)
			}
			return &g
		}
	}
	t.Fatalf("no --genesis-b64 in node args %q", args)
	return nil
}

func TestMetricsIntervalGoesIntoGenesis(t *testing.T) {
	if got := genesisFrom(t, "--metrics-interval-seconds", "30").GetMetricsIntervalSeconds(); got != 30 {
		t.Errorf("metrics_interval_seconds = %d, want 30", got)
	}
	if got := genesisFrom(t).GetMetricsIntervalSeconds(); got != 0 {
		t.Errorf("without the flag metrics_interval_seconds = %d, want 0 (node default)", got)
	}
}
