package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// TestStartWritesNodeKeyAndPassesIdentity: process-mode start writes
// spore/<uuid>/node.key (0600) and gives the node --identity=<uuid>.
func TestStartWritesNodeKeyAndPassesIdentity(t *testing.T) {
	dir, args := startProcess(t)
	var id string
	for _, a := range args {
		if v, ok := strings.CutPrefix(a, "--identity="); ok {
			id = v
		}
	}
	if _, err := uuid.Parse(id); err != nil {
		t.Fatalf("--identity=%q is not a UUID (args %q)", id, args)
	}
	info, err := os.Stat(filepath.Join(dir, "spore", id, "node.key"))
	if err != nil {
		t.Fatalf("node.key for identity %s: %v", id, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("node.key mode = %o, want 600", info.Mode().Perm())
	}
	if info.Size() != 64 {
		t.Errorf("node.key size = %d, want 64", info.Size())
	}
	if _, err := os.Stat(filepath.Join(dir, "spore", id, "parent_leaf.pb")); err == nil {
		t.Error("the first node got a parent_leaf.pb, want none")
	}
	if slices.ContainsFunc(args, func(a string) bool { return strings.HasPrefix(a, "--parent-id") }) {
		t.Errorf("the first node got --parent-id: %q", args)
	}
}

func TestActiveThresholdPercentGoesIntoGenesis(t *testing.T) {
	if got := genesisFrom(t, "--active-threshold-percent", "40").GetSpawnRules().GetActiveThresholdPercent(); got != 40 {
		t.Errorf("active_threshold_percent = %d, want 40", got)
	}
	if got := genesisFrom(t).GetSpawnRules().GetActiveThresholdPercent(); got != 60 {
		t.Errorf("default active_threshold_percent = %d, want 60", got)
	}
}
