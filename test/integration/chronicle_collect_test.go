package integration_test

import (
	"context"
	"encoding/csv"
	"os"
	"path/filepath"
	"testing"
	"time"

	"sporemachine/internal/chronicle"
	"sporemachine/internal/storage"
)

// A real node with metrics_interval_seconds = 1 in Genesis packs snapshots on
// its own, without a manual trigger; a one-shot Chronicle pull from it into an
// empty database then writes sporeprint.csv with that node (ADR 039, d2 5.1
// "Chronicle в прогоне").
func TestOneShotCollectFromNodeWithShortMetricsInterval(t *testing.T) {
	owner := newTestOwner(t)
	genesis, metricsPub, metricsPriv := newGenesis(t, owner, "test-net")
	genesis.MetricsIntervalSeconds = 1
	a := spinNode(t, genesis, "a", nil)

	eventually(t, 5*time.Second, func() bool {
		return len(a.TestAllMetricsObjectIDs()) >= 2
	}, "node should pack snapshots every second by itself")

	store, err := storage.Open(filepath.Join(t.TempDir(), "chronicle.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	s := chronicle.NewSyncer(store, a.Address())
	s.ContactTimeout = 2 * time.Second
	fetched, err := s.Pull(context.Background())
	if err != nil || fetched == 0 {
		t.Fatalf("Pull: fetched=%d err=%v", fetched, err)
	}
	snaps, err := chronicle.ReadSnapshots(store, metricsPub, metricsPriv)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "sporeprint.csv")
	if err := chronicle.WriteSporeprintCSV(snaps, out); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0][0] != "created_at_utc" || rows[1][1] != "a" || rows[1][2] != "" {
		t.Errorf("sporeprint.csv = %v, want a header and one row for node a with an empty parent", rows)
	}
}
