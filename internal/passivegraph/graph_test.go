package passivegraph

import (
	"crypto/ed25519"
	"crypto/rand"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/linkjournal"
	"sporemachine/internal/sporepb"
	"sporemachine/internal/storage"
)

const selfID = "self"

type fixture struct {
	g       *Graph
	store   *storage.Store
	journal *linkjournal.Journal
	priv    ed25519.PrivateKey
	clock   time.Time
}

func newKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return priv
}

func newFixture(t *testing.T, parent *sporepb.Leaf, links []string) *fixture {
	t.Helper()
	st, err := storage.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	f := &fixture{store: st, journal: linkjournal.New(), priv: newKey(t),
		clock: time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)}
	parentID := ""
	if parent != nil {
		parentID = parent.GetBody().GetNodeId()
	}
	f.g, err = New(Config{Store: st, Journal: f.journal, SelfID: selfID, Address: "127.0.0.1:7000",
		ParentID: parentID, PrivateKey: f.priv, ParentLeaf: parent, Links: links})
	if err != nil {
		t.Fatal(err)
	}
	f.g.now = func() time.Time { return f.clock }
	return f
}

func signedLeaf(t *testing.T, priv ed25519.PrivateKey, id string, version int64, links ...string) *sporepb.Leaf {
	t.Helper()
	body := &sporepb.LeafBody{NodeId: id, Address: id + ":7000",
		PublicKey: priv.Public().(ed25519.PublicKey), Version: version, Links: links}
	sig, err := SignBody(priv, body)
	if err != nil {
		t.Fatal(err)
	}
	return &sporepb.Leaf{Body: body, Signature: sig}
}

// storedVersion returns the version of id's leaf in bbolt, or -1 if absent.
func storedVersion(t *testing.T, st *storage.Store, id string) int64 {
	t.Helper()
	all, err := st.Leaves()
	if err != nil {
		t.Fatal(err)
	}
	raw, ok := all[id]
	if !ok {
		return -1
	}
	l := &sporepb.Leaf{}
	if err := proto.Unmarshal(raw, l); err != nil {
		t.Fatal(err)
	}
	return l.GetBody().GetVersion()
}

func checkOwn(t *testing.T, f *fixture, wantVersion int64, wantLinks []string) {
	t.Helper()
	own := f.g.OwnLeaf()
	b := own.GetBody()
	if b.GetVersion() != wantVersion {
		t.Fatalf("own version = %d, want %d", b.GetVersion(), wantVersion)
	}
	if !VerifyLeaf(f.priv.Public().(ed25519.PublicKey), own) {
		t.Fatal("own leaf signature does not verify")
	}
	if len(b.GetLinks()) != len(wantLinks) {
		t.Fatalf("own links = %v, want %v", b.GetLinks(), wantLinks)
	}
	for i := range wantLinks {
		if b.GetLinks()[i] != wantLinks[i] {
			t.Fatalf("own links = %v, want %v", b.GetLinks(), wantLinks)
		}
	}
	if v := storedVersion(t, f.store, selfID); v != wantVersion {
		t.Fatalf("stored own version = %d, want %d", v, wantVersion)
	}
}

func TestNewFirstNode(t *testing.T) {
	f := newFixture(t, nil, []string{"c", "a", "b"})
	checkOwn(t, f, 1, []string{"a", "b", "c"})
	if f.g.LeafCount() != 1 {
		t.Fatalf("LeafCount = %d, want 1", f.g.LeafCount())
	}
}

func TestNewWithParentLeaf(t *testing.T) {
	parentKey := newKey(t)
	parent := signedLeaf(t, parentKey, "parent", 2, selfID)
	f := newFixture(t, parent, []string{"parent"})
	checkOwn(t, f, 1, []string{"parent"})
	if got := f.g.OwnLeaf().GetBody().GetParentId(); got != "parent" {
		t.Fatalf("own parent_id = %q, want parent", got)
	}
	if l, ok := f.g.Leaf("parent"); !ok || l.GetBody().GetVersion() != 2 {
		t.Fatalf("parent leaf not accepted: %v %v", l, ok)
	}
	if storedVersion(t, f.store, "parent") != 2 {
		t.Fatal("parent leaf not persisted")
	}
}

func TestNewRejectsBadParentLeaf(t *testing.T) {
	parent := signedLeaf(t, newKey(t), "parent", 2)
	parent.Signature[0] ^= 0xff
	st, err := storage.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, err = New(Config{Store: st, Journal: linkjournal.New(), SelfID: selfID, PrivateKey: newKey(t), ParentLeaf: parent})
	if err == nil {
		t.Fatal("New: want error for a badly signed parent leaf")
	}
}

func TestSetLinksAndHeartbeatBumpVersion(t *testing.T) {
	f := newFixture(t, nil, []string{"a"})
	f.g.SetLinks([]string{"z", "b"})
	checkOwn(t, f, 2, []string{"b", "z"})
	f.g.Heartbeat()
	checkOwn(t, f, 3, []string{"b", "z"})
}

func TestAccept(t *testing.T) {
	keyA, keyB := newKey(t), newKey(t)
	tests := []struct {
		name        string
		preload     *sporepb.Leaf
		leaf        func(f *fixture) *sporepb.Leaf
		want        bool
		wantVersion int64 // stored version of "x" afterwards, -1 if absent
	}{
		{
			name: "own node_id",
			leaf: func(f *fixture) *sporepb.Leaf { return signedLeaf(t, f.priv, selfID, 9) },
			want: false, wantVersion: -1,
		},
		{
			name: "unsigned v0 for unknown id",
			leaf: func(*fixture) *sporepb.Leaf {
				return &sporepb.Leaf{Body: &sporepb.LeafBody{NodeId: "x", PublicKey: keyA.Public().(ed25519.PublicKey)}}
			},
			want: true, wantVersion: 0,
		},
		{
			name: "bad signature",
			leaf: func(*fixture) *sporepb.Leaf {
				l := signedLeaf(t, keyA, "x", 1)
				l.Signature[0] ^= 0xff
				return l
			},
			want: false, wantVersion: -1,
		},
		{
			name: "tampered body",
			leaf: func(*fixture) *sporepb.Leaf {
				l := signedLeaf(t, keyA, "x", 1, "a")
				l.Body.Links = []string{"evil"}
				return l
			},
			want: false, wantVersion: -1,
		},
		{
			name:    "different key for known id",
			preload: signedLeaf(t, keyA, "x", 1),
			leaf:    func(*fixture) *sporepb.Leaf { return signedLeaf(t, keyB, "x", 5) },
			want:    false, wantVersion: 1,
		},
		{
			name:    "older version",
			preload: signedLeaf(t, keyA, "x", 3),
			leaf:    func(*fixture) *sporepb.Leaf { return signedLeaf(t, keyA, "x", 2) },
			want:    false, wantVersion: 3,
		},
		{
			name:    "equal version",
			preload: signedLeaf(t, keyA, "x", 3),
			leaf:    func(*fixture) *sporepb.Leaf { return signedLeaf(t, keyA, "x", 3, "other") },
			want:    false, wantVersion: 3,
		},
		{
			name:    "newer version",
			preload: signedLeaf(t, keyA, "x", 3),
			leaf:    func(*fixture) *sporepb.Leaf { return signedLeaf(t, keyA, "x", 4) },
			want:    true, wantVersion: 4,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, nil, nil)
			if tc.preload != nil && !f.g.Accept(tc.preload) {
				t.Fatal("preload rejected")
			}
			if got := f.g.Accept(tc.leaf(f)); got != tc.want {
				t.Fatalf("Accept = %v, want %v", got, tc.want)
			}
			if v := storedVersion(t, f.store, "x"); v != tc.wantVersion {
				t.Fatalf("stored version = %d, want %d", v, tc.wantVersion)
			}
			memVersion := int64(-1)
			if l, ok := f.g.Leaf("x"); ok {
				memVersion = l.GetBody().GetVersion()
			}
			if memVersion != tc.wantVersion {
				t.Fatalf("memory version = %d, want %d", memVersion, tc.wantVersion)
			}
			if v := f.g.OwnLeaf().GetBody().GetVersion(); v != 1 {
				t.Fatalf("own leaf changed to version %d", v)
			}
		})
	}
}

func TestCleanupTombstoneAndResurrection(t *testing.T) {
	f := newFixture(t, nil, nil)
	keyDead, keyAlive := newKey(t), newKey(t)
	t0 := f.clock
	if !f.g.Accept(signedLeaf(t, keyDead, "dead", 3)) || !f.g.Accept(signedLeaf(t, keyAlive, "alive", 1)) {
		t.Fatal("initial accept failed")
	}
	// "alive" keeps growing; "dead" does not.
	f.clock = t0.Add(4 * HeartbeatInterval)
	if !f.g.Accept(signedLeaf(t, keyAlive, "alive", 2)) {
		t.Fatal("alive v2 rejected")
	}
	// Exactly 5 heartbeats is not yet dead.
	f.clock = t0.Add(5 * HeartbeatInterval)
	f.g.Cleanup()
	if _, ok := f.g.Leaf("dead"); !ok {
		t.Fatal("leaf removed at exactly 5 heartbeats")
	}
	// Past 5 heartbeats: "dead" goes; own leaf is never a candidate.
	f.clock = t0.Add(5*HeartbeatInterval + time.Second)
	f.g.Cleanup()

	if _, ok := f.g.Leaf("dead"); ok {
		t.Fatal("dead leaf still in memory")
	}
	if storedVersion(t, f.store, "dead") != -1 {
		t.Fatal("dead leaf still in bbolt")
	}
	if !f.g.HasTombstone("dead") {
		t.Fatal("no tombstone for dead leaf")
	}
	if _, ok := f.g.Leaf("alive"); !ok {
		t.Fatal("growing leaf was removed")
	}
	if _, ok := f.g.Leaf(selfID); !ok || storedVersion(t, f.store, selfID) != 1 {
		t.Fatal("own leaf was removed")
	}
	j := f.journal.Pending()
	if len(j) != 1 {
		t.Fatalf("journal = %v, want one TOMBSTONE", j)
	}
	wantDetail := "last_seen=" + t0.Format(time.RFC3339)
	if j[0].GetEvent() != sporepb.LinkEvent_TOMBSTONE || j[0].GetPeerNodeId() != "dead" || j[0].GetDetail() != wantDetail {
		t.Fatalf("journal entry = %v, want TOMBSTONE dead %q", j[0], wantDetail)
	}

	// Versions up to the tombstone version are stale copies: rejected silently.
	for _, v := range []int64{2, 3} {
		if f.g.Accept(signedLeaf(t, keyDead, "dead", v)) {
			t.Fatalf("dead v%d accepted over tombstone v3", v)
		}
	}
	if n := len(f.journal.Pending()); n != 1 {
		t.Fatalf("journal grew on rejected leaf: %d entries", n)
	}

	// A newer version is a real resurrection.
	if !f.g.Accept(signedLeaf(t, keyDead, "dead", 4)) {
		t.Fatal("dead v4 rejected")
	}
	if f.g.HasTombstone("dead") {
		t.Fatal("tombstone not removed")
	}
	if storedVersion(t, f.store, "dead") != 4 {
		t.Fatal("resurrected leaf not persisted")
	}
	j = f.journal.Pending()
	if len(j) != 2 || j[1].GetEvent() != sporepb.LinkEvent_TOMBSTONE_REMOVED || j[1].GetPeerNodeId() != "dead" {
		t.Fatalf("journal = %v, want TOMBSTONE_REMOVED for dead", j)
	}
}

func leafIDs(leaves []*sporepb.Leaf) []string {
	out := make([]string, 0, len(leaves))
	for _, l := range leaves {
		out = append(out, l.GetBody().GetNodeId())
	}
	sort.Strings(out)
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestDiff(t *testing.T) {
	f := newFixture(t, nil, nil)
	// "d" dies with a tombstone at version 1.
	if !f.g.Accept(signedLeaf(t, newKey(t), "d", 1)) {
		t.Fatal("accept d")
	}
	f.clock = f.clock.Add(6 * HeartbeatInterval)
	if !f.g.Accept(signedLeaf(t, newKey(t), "a", 3)) || !f.g.Accept(signedLeaf(t, newKey(t), "b", 2)) {
		t.Fatal("accept a/b")
	}
	f.g.Cleanup()
	if !f.g.HasTombstone("d") {
		t.Fatal("setup: no tombstone for d")
	}

	tests := []struct {
		name       string
		remote     map[string]int64
		wantNewer  []string
		wantWanted []string
	}{
		{"empty remote", map[string]int64{}, []string{"a", "b", selfID}, nil},
		{"mixed", map[string]int64{selfID: 1, "a": 2, "b": 5, "d": 1, "e": 4}, []string{"a"}, []string{"b", "e"}},
		{"remote newer self and d above tombstone", map[string]int64{selfID: 99, "a": 3, "b": 2, "d": 2}, nil, []string{"d"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			newer, wanted := f.g.Diff(tc.remote)
			if got := leafIDs(newer); !equalStrings(got, tc.wantNewer) {
				t.Fatalf("newer = %v, want %v", got, tc.wantNewer)
			}
			if !equalStrings(wanted, tc.wantWanted) {
				t.Fatalf("wanted = %v, want %v", wanted, tc.wantWanted)
			}
		})
	}
}

func TestQueries(t *testing.T) {
	f := newFixture(t, nil, []string{"a"})
	keyA := newKey(t)
	if !f.g.Accept(signedLeaf(t, keyA, "a", 1, "self", "b")) || !f.g.Accept(signedLeaf(t, newKey(t), "b", 1)) {
		t.Fatal("accept")
	}
	if n := f.g.LeafCount(); n != 3 {
		t.Fatalf("LeafCount = %d, want 3", n)
	}

	peers := f.g.Peers(map[string]bool{"b": true})
	if len(peers) != 1 || peers[0].ID != "a" || peers[0].Address != "a:7000" {
		t.Fatalf("Peers(exclude b) = %v, want [a a:7000]", peers)
	}
	var ids []string
	for _, p := range f.g.Peers(nil) {
		ids = append(ids, p.ID)
	}
	sort.Strings(ids)
	if !equalStrings(ids, []string{"a", "b"}) {
		t.Fatalf("Peers(nil) = %v, want [a b]", ids)
	}

	if n, ok := f.g.LinkCount("a"); !ok || n != 2 {
		t.Fatalf("LinkCount(a) = %d %v, want 2 true", n, ok)
	}
	if n, ok := f.g.LinkCount(selfID); !ok || n != 1 {
		t.Fatalf("LinkCount(self) = %d %v, want 1 true", n, ok)
	}
	if _, ok := f.g.LinkCount("nobody"); ok {
		t.Fatal("LinkCount(unknown) ok")
	}
	if pub, ok := f.g.PublicKey("a"); !ok || !pub.Equal(keyA.Public()) {
		t.Fatal("PublicKey(a) mismatch")
	}
	if _, ok := f.g.PublicKey("nobody"); ok {
		t.Fatal("PublicKey(unknown) ok")
	}
}

func TestAddBirthLeaf(t *testing.T) {
	f := newFixture(t, nil, nil)
	pub := newKey(t).Public().(ed25519.PublicKey)
	if !f.g.AddBirthLeaf("child", "10.0.0.2:7000", pub) {
		t.Fatal("AddBirthLeaf rejected")
	}
	l, ok := f.g.Leaf("child")
	if !ok {
		t.Fatal("birth leaf not stored")
	}
	b := l.GetBody()
	if b.GetVersion() != 0 || b.GetParentId() != selfID || b.GetAddress() != "10.0.0.2:7000" || !ed25519.PublicKey(b.GetPublicKey()).Equal(pub) {
		t.Fatalf("birth leaf = %v", b)
	}
	if len(l.GetSignature()) != 0 {
		t.Fatal("birth leaf should be unsigned")
	}
	if storedVersion(t, f.store, "child") != 0 {
		t.Fatal("birth leaf not persisted")
	}
}
