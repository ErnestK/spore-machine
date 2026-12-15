// Package nodefiles holds the two files a new node finds in its working
// directory: node.key with its Ed25519 private key and,
// for every node but the first, parent_leaf.pb with its parent's signed leaf.
// They are written by the parent's norn (or Primogenitor for the first node)
// next to the binary, so the key is not visible in ps or logs. Anyone with
// access to the machine can still read it; real protection is future work.
package nodefiles

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"google.golang.org/protobuf/proto"

	"sporemachine/internal/sporepb"
)

const (
	KeyFile        = "node.key"
	ParentLeafFile = "parent_leaf.pb"
	KeyMode        = 0o600
)

// File is one file to place next to the node binary.
type File struct {
	Name string
	Mode int64
	Data []byte
}

// KeyBytes is the content of node.key: the raw 64-byte Ed25519 private key.
func KeyBytes(priv ed25519.PrivateKey) []byte {
	return append([]byte(nil), priv...)
}

// ForChild builds node.key and, when parentLeaf is not nil, parent_leaf.pb.
func ForChild(priv ed25519.PrivateKey, parentLeaf *sporepb.Leaf) ([]File, error) {
	files := []File{{Name: KeyFile, Mode: KeyMode, Data: KeyBytes(priv)}}
	if parentLeaf != nil {
		raw, err := proto.Marshal(parentLeaf)
		if err != nil {
			return nil, err
		}
		files = append(files, File{Name: ParentLeafFile, Mode: 0o644, Data: raw})
	}
	return files, nil
}

// WriteDir writes files into dir, creating it.
func WriteDir(dir string, files []File) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(dir, f.Name), f.Data, os.FileMode(f.Mode)); err != nil {
			return err
		}
	}
	return nil
}

// ReadKey reads node.key from dir. A missing or malformed key is an error:
// the node does not start without it.
func ReadKey(dir string) (ed25519.PrivateKey, error) {
	raw, err := os.ReadFile(filepath.Join(dir, KeyFile))
	if err != nil {
		return nil, fmt.Errorf("nodefiles: read %s: %w", KeyFile, err)
	}
	if len(raw) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("nodefiles: %s has %d bytes, want %d", KeyFile, len(raw), ed25519.PrivateKeySize)
	}
	return ed25519.PrivateKey(raw), nil
}

// ReadParentLeaf reads parent_leaf.pb from dir; (nil, nil) when it is absent
// (the first node).
func ReadParentLeaf(dir string) (*sporepb.Leaf, error) {
	raw, err := os.ReadFile(filepath.Join(dir, ParentLeafFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("nodefiles: read %s: %w", ParentLeafFile, err)
	}
	leaf := &sporepb.Leaf{}
	if err := proto.Unmarshal(raw, leaf); err != nil {
		return nil, fmt.Errorf("nodefiles: parse %s: %w", ParentLeafFile, err)
	}
	return leaf, nil
}
