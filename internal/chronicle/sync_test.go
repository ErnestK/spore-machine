package chronicle

import (
	"context"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"sporemachine/internal/sporepb"
	"sporemachine/internal/storage"
)

func openStore(t *testing.T) *storage.Store {
	t.Helper()
	s, err := storage.Open(filepath.Join(t.TempDir(), "chronicle.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// A node that accepts the connection and never answers: Pull gives up after
// ContactTimeout, so the biome can try the next node in time.
func TestPullGivesUpOnSilentNodeAfterContactTimeout(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			defer c.Close() // hold it open, say nothing
		}
	}()

	s := NewSyncer(openStore(t), lis.Addr().String())
	s.ContactTimeout = 200 * time.Millisecond
	start := time.Now()
	if _, err := s.Pull(context.Background()); err == nil {
		t.Fatal("Pull from a silent node returned nil error")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("Pull took %s with a contact timeout of 200ms", took)
	}
}

type shortChildren struct {
	sporepb.UnimplementedNodeServiceServer
}

func (shortChildren) GossipRound(context.Context, *sporepb.GossipExchange) (*sporepb.GossipExchange, error) {
	return &sporepb.GossipExchange{MetricsRootHash: []byte("different root")}, nil
}

func (shortChildren) MerkleChildren(context.Context, *sporepb.MerkleChildrenRequest) (*sporepb.MerkleChildrenResponse, error) {
	return &sporepb.MerkleChildrenResponse{}, nil // no nodes for the requested path
}

// A node that answers fewer Merkle nodes than asked is an error, not an
// empty success: otherwise a collection would pass with no data.
func TestPullRejectsShortMerkleAnswer(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	sporepb.RegisterNodeServiceServer(srv, shortChildren{})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	_, err = NewSyncer(openStore(t), lis.Addr().String()).Pull(context.Background())
	if err == nil || !strings.Contains(err.Error(), "merkle nodes") {
		t.Errorf("err = %v, want a short-answer error", err)
	}
}
