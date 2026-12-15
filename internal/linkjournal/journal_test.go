package linkjournal

import (
	"sync"
	"testing"
	"time"

	"sporemachine/internal/sporepb"
)

func seqs(entries []*sporepb.LinkJournalEntry) []int64 {
	out := make([]int64, len(entries))
	for i, e := range entries {
		out[i] = e.GetSeq()
	}
	return out
}

func TestSeqStartsAtOneAndIsNeverReused(t *testing.T) {
	j := New()
	j.Append(sporepb.LinkEvent_LINK_ADD, "a", DetailBornFrom)
	j.Append(sporepb.LinkEvent_LINK_ADD, "b", DetailFriendAccepted)
	if got := seqs(j.Pending()); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("seqs = %v, want [1 2]", got)
	}
	j.MarkExported(2)
	if n := len(j.Pending()); n != 0 {
		t.Fatalf("pending after export = %d, want 0", n)
	}
	j.Append(sporepb.LinkEvent_LINK_REMOVE, "a", DetailPingTimeout)
	if got := seqs(j.Pending()); len(got) != 1 || got[0] != 3 {
		t.Fatalf("seqs after export = %v, want [3]", got)
	}
}

func TestMarkExportedDropsOnlyUpTo(t *testing.T) {
	j := New()
	for i := 0; i < 3; i++ {
		j.Append(sporepb.LinkEvent_LINK_ADD, "p", "")
	}
	snap := j.Pending()
	upTo := snap[len(snap)-1].GetSeq()
	// Appended after the snapshot was taken: must survive MarkExported.
	j.Append(sporepb.LinkEvent_LINK_REMOVE, "late", DetailEvicted)
	j.MarkExported(upTo)

	got := j.Pending()
	if len(got) != 1 || got[0].GetSeq() != 4 || got[0].GetPeerNodeId() != "late" {
		t.Fatalf("pending = %v, want only seq 4 (late)", got)
	}
	// Exporting a seq below everything pending drops nothing.
	j.MarkExported(2)
	if n := len(j.Pending()); n != 1 {
		t.Fatalf("pending = %d, want 1", n)
	}
}

func TestConcurrentAppend(t *testing.T) {
	const goroutines, perG = 16, 100
	j := New()
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				j.Append(sporepb.LinkEvent_LINK_ADD, "p", "")
			}
		}()
	}
	wg.Wait()
	got := j.Pending()
	if len(got) != goroutines*perG {
		t.Fatalf("pending = %d, want %d", len(got), goroutines*perG)
	}
	for i, e := range got {
		if e.GetSeq() != int64(i+1) {
			t.Fatalf("entry %d has seq %d, want contiguous %d", i, e.GetSeq(), i+1)
		}
	}
}

func TestTimeUTCIsRFC3339UTC(t *testing.T) {
	j := New()
	loc := time.FixedZone("UTC+5", 5*3600)
	j.now = func() time.Time { return time.Date(2026, 12, 15, 15, 4, 5, 0, loc) }
	j.Append(sporepb.LinkEvent_TOMBSTONE, "x", "")
	got := j.Pending()[0].GetTimeUtc()
	if want := "2026-12-15T10:04:05Z"; got != want {
		t.Fatalf("time_utc = %q, want %q", got, want)
	}
	if _, err := time.Parse(time.RFC3339, got); err != nil {
		t.Fatalf("time_utc not RFC3339: %v", err)
	}
}
