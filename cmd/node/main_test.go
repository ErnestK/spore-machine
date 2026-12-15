package main

import (
	"encoding/base64"
	"net"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/sporepb"
)

// buildNode builds the real node binary into a temp directory.
func buildNode(t *testing.T) string {
	t.Helper()
	binPath := filepath.Join(t.TempDir(), "node-under-test")
	if out, err := exec.Command("go", "build", "-o", binPath, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/node: %v\n%s", err, out)
	}
	return binPath
}

// TestMissingGenesisFlagFails builds the real node binary and runs it with
// no flags at all, verifying it fails fast (non-zero exit) rather than
// hanging or panicking, per main()'s "--genesis-b64 is required" check.
// Built as a real binary (not re-exec'd via the test binary) to avoid `go
// test`'s own flags colliding with main's flag.Parse().
func TestMissingGenesisFlagFails(t *testing.T) {
	binPath := filepath.Join(t.TempDir(), "node-under-test")
	build := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build ./cmd/node: %v\n%s", err, out)
	}

	run := exec.Command(binPath)
	out, err := run.CombinedOutput()
	if err == nil {
		t.Fatalf("node binary exited 0 with no flags, want a non-zero exit (missing --genesis-b64); output:\n%s", out)
	}
}

// TestMissingNodeKeyFails: started in an empty directory (no node.key) the
// node exits non-zero naming node.key and never starts listening.
func TestMissingNodeKeyFails(t *testing.T) {
	bin := buildNode(t)
	raw, err := proto.Marshal(&sporepb.Genesis{MetricsIntervalSeconds: 30})
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	lis.Close()

	run := exec.Command(bin, "--genesis-b64="+base64.StdEncoding.EncodeToString(raw), "--identity=nokey", "--host=127.0.0.1", "--port="+strconv.Itoa(port))
	run.Dir = t.TempDir()
	done := make(chan struct{})
	var out []byte
	go func() { out, err = run.CombinedOutput(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		_ = run.Process.Kill()
		<-done
		t.Fatal("node without node.key kept running, want a fast exit")
	}
	if err == nil {
		t.Fatalf("node without node.key exited 0; output:\n%s", out)
	}
	if !strings.Contains(string(out), "node.key") {
		t.Errorf("error output does not mention node.key:\n%s", out)
	}
	if conn, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(port), 200*time.Millisecond); err == nil {
		conn.Close()
		t.Errorf("something listens on port %d after the node exited", port)
	}
}
