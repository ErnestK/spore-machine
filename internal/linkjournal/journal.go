// Package linkjournal is the node's journal of active-link changes and
// tombstones. activelist and passivegraph append to it;
// node-metrics takes the entries not yet exported into each snapshot (delta)
// and, after the snapshot is saved, tells the journal to drop them.
package linkjournal

import (
	"sync"
	"time"

	"sporemachine/internal/sporepb"
)

// Reasons written in Detail.
const (
	DetailBornFrom       = "born_from"
	DetailGaveBirth      = "gave_birth"
	DetailFriendAccepted = "friend_accepted"
	DetailForce          = "force"
	DetailPingTimeout    = "ping_timeout"
	DetailEvicted        = "evicted"
	DetailNotNeighbour   = "not_neighbour"
)

// Journal is append-only in seq: numbers are never reused, even after
// exported entries are dropped from memory.
type Journal struct {
	mu      sync.Mutex
	nextSeq int64
	pending []*sporepb.LinkJournalEntry

	now func() time.Time // for tests
}

func New() *Journal {
	return &Journal{nextSeq: 1, now: time.Now}
}

// Append records one event with the next seq and the node's own clock.
func (j *Journal) Append(event sporepb.LinkEvent, peer, detail string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.pending = append(j.pending, &sporepb.LinkJournalEntry{
		Seq:        j.nextSeq,
		TimeUtc:    j.now().UTC().Format(time.RFC3339),
		Event:      event,
		PeerNodeId: peer,
		Detail:     detail,
	})
	j.nextSeq++
}

// Pending returns a copy of the entries not yet exported.
func (j *Journal) Pending() []*sporepb.LinkJournalEntry {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := make([]*sporepb.LinkJournalEntry, len(j.pending))
	copy(out, j.pending)
	return out
}

// MarkExported drops entries with seq <= upTo. Entries appended after the
// matching Pending call have a larger seq and stay for the next snapshot.
func (j *Journal) MarkExported(upTo int64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	i := 0
	for i < len(j.pending) && j.pending[i].GetSeq() <= upTo {
		i++
	}
	j.pending = append([]*sporepb.LinkJournalEntry(nil), j.pending[i:]...)
}
