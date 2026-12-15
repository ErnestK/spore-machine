package integration_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"sporemachine/internal/sporepb"
)

// Node B starts empty, A holds N objects; B's gossip round detects the
// data_root_hash mismatch and pulls the missing objects via the batched
// Merkle walk (GossipExchange never carries an object ID list, only root
// hashes and the graph version map).
//
// One round's syncTree call walks every level of the tree synchronously, so a
// single TriggerGossipRound is enough to fully converge.
func TestMerkleSyncConvergesFromEmpty(t *testing.T) {
	owner := newTestOwner(t)
	genesis, _, _ := newGenesis(t, owner, "test-net")

	a := spinNode(t, genesis, "a", nil)
	b := spinNode(t, genesis, "b", a)

	const n = 12
	ids := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		ids = append(ids, submitFile(t, a.Address(), owner, fmt.Sprintf("payload-%d", i)))
	}

	b.TriggerGossipRound()

	eventually(t, 5*time.Second, func() bool {
		for _, id := range ids {
			if !objectExistsOn(t, b.Address(), sporepb.TreeKind_DATA, id) {
				return false
			}
		}
		return true
	}, "B should have pulled all %d objects from A via Merkle sync", n)
}

// A initiates a round with B while A also lacks objects B has; within that one
// exchange only the initiator (A) downloads — the responder (B) does not push
// its extra objects back: HandleGossipRound only answers with the responder's
// own state and never dials out itself.
func TestOnlyInitiatorPullsInAnExchange(t *testing.T) {
	owner := newTestOwner(t)
	genesis, _, _ := newGenesis(t, owner, "test-net")

	b := spinNode(t, genesis, "b", nil)
	a := spinNode(t, genesis, "a", b) // A is B's child: they are neighbours from the start

	// Give A one exclusive object, B a different exclusive object.
	aOnly := submitFile(t, a.Address(), owner, "a-only-payload")
	bOnly := submitFile(t, b.Address(), owner, "b-only-payload")

	a.TriggerGossipRound() // A initiates against B

	eventually(t, 3*time.Second, func() bool {
		return objectExistsOn(t, a.Address(), sporepb.TreeKind_DATA, bOnly)
	}, "A (initiator) should have pulled B's object")

	// B (responder in that same exchange) must NOT have pulled A's object.
	if objectExistsOn(t, b.Address(), sporepb.TreeKind_DATA, aOnly) {
		t.Fatalf("B (responder) pulled A's object in the same exchange — should only happen if B later initiates its own round")
	}
}

func submitFile(t *testing.T, addr string, owner testOwner, payload string) []byte {
	t.Helper()
	client, closeConn := dial(t, addr)
	defer closeConn()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ack, err := client.SubmitData(ctx, signedFile(t, owner, []byte(payload)))
	if err != nil || !ack.GetAccepted() {
		t.Fatalf("submitFile(%s): err=%v accepted=%v", addr, err, ack.GetAccepted())
	}
	return ack.GetObjectId()
}
