package metrics

import (
	"path/filepath"
	"testing"

	"sporemachine/internal/linkjournal"
	"sporemachine/internal/sporepb"
)

// The link journal is a delta: entries leave memory only after the snapshot
// carrying them is saved.

func TestCycle_DropsJournalAfterSave(t *testing.T) {
	c, store, _ := newTestCollector(t, filepath.Join(t.TempDir(), "test.db"))
	defer store.Close()
	c.journal.Append(sporepb.LinkEvent_LINK_ADD, "peer-1", linkjournal.DetailFriendAccepted)
	c.journal.Append(sporepb.LinkEvent_LINK_REMOVE, "peer-1", linkjournal.DetailEvicted)

	c.cycle()

	if got := c.journal.Pending(); len(got) != 0 {
		t.Fatalf("pending after a saved snapshot = %d entries, want 0", len(got))
	}
}

func TestCycle_KeepsJournalWhenSaveFails(t *testing.T) {
	c, store, _ := newTestCollector(t, filepath.Join(t.TempDir(), "test.db"))
	c.journal.Append(sporepb.LinkEvent_LINK_ADD, "peer-1", linkjournal.DetailFriendAccepted)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	c.cycle()

	if got := c.journal.Pending(); len(got) != 1 {
		t.Fatalf("pending after a failed save = %d entries, want 1 (kept for the next snapshot)", len(got))
	}
}

func TestCycle_LaterEntriesWaitForNextCycle(t *testing.T) {
	c, store, _ := newTestCollector(t, filepath.Join(t.TempDir(), "test.db"))
	defer store.Close()
	c.journal.Append(sporepb.LinkEvent_LINK_ADD, "peer-1", linkjournal.DetailFriendAccepted)
	c.cycle()

	c.journal.Append(sporepb.LinkEvent_LINK_ADD, "peer-2", linkjournal.DetailGaveBirth)
	got := c.journal.Pending()
	if len(got) != 1 || got[0].GetPeerNodeId() != "peer-2" || got[0].GetSeq() != 2 {
		t.Fatalf("pending = %v, want only peer-2 with seq 2", got)
	}

	c.cycle()
	if got := c.journal.Pending(); len(got) != 0 {
		t.Fatalf("pending after the next cycle = %d entries, want 0", len(got))
	}
}
