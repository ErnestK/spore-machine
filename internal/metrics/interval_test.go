package metrics

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"sporemachine/internal/storage"
)

func TestIntervalFromGenesis(t *testing.T) {
	for _, tc := range []struct {
		seconds int32
		want    time.Duration
	}{
		{0, 3 * time.Minute},
		{-5, 3 * time.Minute},
		{30, 30 * time.Second},
		{1, time.Second},
	} {
		if got := IntervalFromGenesis(tc.seconds); got != tc.want {
			t.Errorf("IntervalFromGenesis(%d) = %s, want %s", tc.seconds, got, tc.want)
		}
	}
}

// Run packs a snapshot on every tick of the interval it was given.
func TestRunPacksSnapshotsAtTheInterval(t *testing.T) {
	c, store, _ := newTestCollector(t, filepath.Join(t.TempDir(), "n.db"))
	c.interval = 40 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.Run(ctx)
		close(done)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for countStoredObjects(t, store, storage.TreeMetrics) < 3 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if n := countStoredObjects(t, store, storage.TreeMetrics); n < 3 {
		t.Errorf("snapshots after ~2s at 40ms = %d, want at least 3", n)
	}
}

func TestNewWithoutIntervalUsesDefault(t *testing.T) {
	c, _, _ := newTestCollector(t, filepath.Join(t.TempDir(), "n.db"))
	if c.interval != DefaultInterval {
		t.Errorf("interval = %s, want %s", c.interval, DefaultInterval)
	}
}
