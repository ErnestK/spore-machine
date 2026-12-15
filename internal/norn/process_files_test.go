package norn

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/nodefiles"
	"sporemachine/internal/sporepb"
)

// TestSpawnProcessWritesChildFiles: PROCESS-mode spawn puts node.key and
// parent_leaf.pb into spore/<id>/, records the birth leaf, and runs the child
// in that directory without --seed-contacts or --generation, which the node
// binary does not define (it would exit on them).
func TestSpawnProcessWritesChildFiles(t *testing.T) {
	workDir := t.TempDir()
	out := t.TempDir()
	argsFile := filepath.Join(out, "args")
	cwdFile := filepath.Join(out, "cwd")
	script := filepath.Join(out, "fake-node.sh")
	// Write to temp names and rename, so the test never reads a half-written file.
	body := "#!/bin/sh\npwd -P > " + cwdFile + ".tmp\nfor a in \"$@\"; do echo \"$a\"; done > " + argsFile + ".tmp\n" +
		"mv " + cwdFile + ".tmp " + cwdFile + "\nmv " + argsFile + ".tmp " + argsFile + "\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}

	g := newFakeGraph()
	n := &Norn{genesis: &sporepb.Genesis{}, ownIdentity: "parent-id", nodeBinary: script, graph: g, workDir: workDir}
	const child = "child-xyz"
	if _, err := n.spawn(child); err != nil {
		t.Fatalf("spawn: %v", err)
	}

	dir := filepath.Join(workDir, "spore", child)
	info, err := os.Stat(filepath.Join(dir, nodefiles.KeyFile))
	if err != nil {
		t.Fatalf("node.key: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("node.key mode = %o, want 600", info.Mode().Perm())
	}
	if info.Size() != 64 {
		t.Errorf("node.key size = %d, want 64", info.Size())
	}
	leaf, err := nodefiles.ReadParentLeaf(dir)
	if err != nil || leaf == nil {
		t.Fatalf("parent_leaf.pb: leaf=%v err=%v", leaf, err)
	}
	if !proto.Equal(leaf, g.OwnLeaf()) {
		t.Errorf("parent_leaf.pb = %v, want the graph's own leaf %v", leaf, g.OwnLeaf())
	}

	g.mu.Lock()
	pub, ok := g.births[child]
	g.mu.Unlock()
	if !ok {
		t.Fatal("no birth leaf recorded for the child")
	}
	key, err := nodefiles.ReadKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !pub.Equal(key.Public()) {
		t.Error("birth leaf key does not match node.key")
	}

	// The child runs asynchronously; wait for the script to write its files.
	var args, cwd []byte
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		args, _ = os.ReadFile(argsFile)
		cwd, _ = os.ReadFile(cwdFile)
		if len(args) > 0 && len(cwd) > 0 {
			break
		}
	}
	wantDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(cwd)); got != wantDir {
		t.Errorf("child cwd = %q, want %q", got, wantDir)
	}
	for _, flag := range []string{"--seed-contacts", "--generation"} {
		if strings.Contains(string(args), flag) {
			t.Errorf("child args contain %s: %q", flag, args)
		}
	}
	if !strings.Contains(string(args), "--identity="+child) {
		t.Errorf("child args = %q, want --identity=%s", args, child)
	}
}
