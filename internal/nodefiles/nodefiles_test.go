package nodefiles

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/sporepb"
)

func newKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return priv
}

func testLeaf() *sporepb.Leaf {
	return &sporepb.Leaf{
		Body:      &sporepb.LeafBody{NodeId: "parent", Address: "10.0.0.1:7000", Version: 3, Links: []string{"a", "b"}},
		Signature: []byte("sig"),
	}
}

func TestForChild(t *testing.T) {
	priv := newKey(t)
	tests := []struct {
		name      string
		leaf      *sporepb.Leaf
		wantFiles int
	}{
		{"first node", nil, 1},
		{"child", testLeaf(), 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			files, err := ForChild(priv, tc.leaf)
			if err != nil {
				t.Fatal(err)
			}
			if len(files) != tc.wantFiles {
				t.Fatalf("got %d files, want %d", len(files), tc.wantFiles)
			}
			k := files[0]
			if k.Name != KeyFile || k.Mode != 0o600 || len(k.Data) != ed25519.PrivateKeySize || !bytes.Equal(k.Data, priv) {
				t.Fatalf("bad key file: name=%q mode=%o len=%d", k.Name, k.Mode, len(k.Data))
			}
			if tc.leaf == nil {
				return
			}
			p := files[1]
			if p.Name != ParentLeafFile {
				t.Fatalf("second file = %q, want %q", p.Name, ParentLeafFile)
			}
			got := &sporepb.Leaf{}
			if err := proto.Unmarshal(p.Data, got); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(got, tc.leaf) {
				t.Fatalf("parent leaf mismatch: %v", got)
			}
		})
	}
}

func TestWriteDirRoundTrip(t *testing.T) {
	priv := newKey(t)
	leaf := testLeaf()
	files, err := ForChild(priv, leaf)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "node")
	if err := WriteDir(dir, files); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(filepath.Join(dir, KeyFile))
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("node.key mode = %o, want 600", st.Mode().Perm())
	}
	gotKey, err := ReadKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !gotKey.Equal(priv) {
		t.Fatal("key mismatch after round-trip")
	}
	gotLeaf, err := ReadParentLeaf(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(gotLeaf, leaf) {
		t.Fatalf("parent leaf mismatch: %v", gotLeaf)
	}
}

func TestReadKeyErrors(t *testing.T) {
	tests := []struct {
		name string
		data []byte // nil: no file
	}{
		{"missing", nil},
		{"short", make([]byte, 32)},
		{"long", make([]byte, 65)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.data != nil {
				if err := os.WriteFile(filepath.Join(dir, KeyFile), tc.data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := ReadKey(dir); err == nil {
				t.Fatal("ReadKey: want error")
			}
		})
	}
}

func TestReadParentLeafAbsentAndCorrupt(t *testing.T) {
	dir := t.TempDir()
	leaf, err := ReadParentLeaf(dir)
	if leaf != nil || err != nil {
		t.Fatalf("absent: got (%v, %v), want (nil, nil)", leaf, err)
	}
	// 0xff is an invalid tag (field 0 is reserved), so Unmarshal fails.
	if err := os.WriteFile(filepath.Join(dir, ParentLeafFile), []byte{0xff, 0xff, 0xff}, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadParentLeaf(dir); err == nil {
		t.Fatal("corrupt: want error")
	}
}
