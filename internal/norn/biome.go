package norn

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"sporemachine/internal/spawnproto"
	"sporemachine/internal/sporepb"
)

const (
	reconnectDelay = 2 * time.Second
	// defaultDecisionTimeout is used when an Offer carries no deadline.
	defaultDecisionTimeout = 10 * time.Second
)

// session is one connection to the biome. Only the goroutine that runs
// biomeSession sends on the stream; a helper goroutine only reads from it.
type session struct {
	stream   sporepb.Spawn_QueueClient
	hostname string
	paused   *bool // survives reconnects: true while the node says "pause"
}

func (s *session) send(m *sporepb.NornMessage) error { return s.stream.Send(m) }

func (s *session) ready() error {
	return s.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Ready{Ready: &sporepb.Ready{RequesterMachine: s.hostname}}})
}

func (s *session) pause() error {
	return s.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Pause{Pause: &sporepb.Pause{}}})
}

func (s *session) decline(offerID, reason string) error {
	return s.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Decline{Decline: &sporepb.Decline{OfferId: offerID, Reason: reason}}})
}

func (s *session) confirm(offerID, nodeUUID string) error {
	return s.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Confirm{Confirm: &sporepb.Confirm{OfferId: offerID, NodeUuid: nodeUUID}}})
}

// applySignal records the node's latest wish and, when connected, tells the biome.
func (s *session) applySignal(sig spawnproto.SpawnSignal) error {
	switch sig {
	case spawnproto.SignalPause:
		*s.paused = true
		return s.pause()
	case spawnproto.SignalResume:
		*s.paused = false
		return s.ready()
	}
	return nil
}

// runBiome keeps one long stream to the biome and reconnects when it breaks.
// The node, not norn,
// decides whether to agree; norn only relays the offer and the answer.
func (n *Norn) runBiome(ctx context.Context, biomeAddr string) {
	paused := false
	for ctx.Err() == nil {
		if err := n.biomeSession(ctx, biomeAddr, &paused); err != nil && ctx.Err() == nil {
			log.Printf("norn: biome stream ended: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(reconnectDelay):
		}
	}
}

func (n *Norn) biomeSession(ctx context.Context, biomeAddr string, paused *bool) error {
	conn, err := grpc.NewClient(biomeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := sporepb.NewSpawnClient(conn).Queue(sctx)
	if err != nil {
		return err
	}

	hostname := n.hostname
	if hostname == "" {
		hostname, _ = os.Hostname() // inside a machine container this is the machine's name
	}
	ses := &session{stream: stream, hostname: hostname, paused: paused}
	return n.run(ctx, sctx, ses)
}

// run is the session loop; it returns an error when the stream breaks.
func (n *Norn) run(ctx, sctx context.Context, ses *session) error {
	// A pause the node already sent (for example a full active list) must be
	// known before the first Ready, or the norn would stand in the queue for a moment.
	for drained := false; !drained; {
		select {
		case sig := <-n.signals:
			*ses.paused = sig == spawnproto.SignalPause
		default:
			drained = true
		}
	}
	if !*ses.paused {
		if err := ses.ready(); err != nil {
			return err
		}
	}

	offers := make(chan receivedOffer)
	readErr := make(chan error, 1)
	go func() {
		for {
			msg, err := ses.stream.Recv()
			if err != nil {
				readErr <- err
				return
			}
			if offer := msg.GetOffer(); offer != nil {
				// The deadline counts from the moment the offer arrives, even if
				// this norn is still busy with an earlier install.
				select {
				case offers <- receivedOffer{offer: offer, at: time.Now()}:
				case <-sctx.Done():
					return
				}
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-readErr:
			return err
		case sig := <-n.signals:
			if err := ses.applySignal(sig); err != nil {
				return err
			}
		case ro := <-offers:
			if err := n.handleOffer(ctx, ses, ro.offer, ro.at); err != nil {
				return err
			}
		}
	}
}

type receivedOffer struct {
	offer *sporepb.Offer
	at    time.Time
}

// handleOffer asks the node and answers the biome. If the offer's deadline
// passes before the node answers, norn installs nothing and says "expired":
// the biome has already given (or is about to give) the machine to someone else.
func (n *Norn) handleOffer(ctx context.Context, ses *session, offer *sporepb.Offer, receivedAt time.Time) error {
	timeout := time.Duration(offer.GetDecisionTimeoutMs()) * time.Millisecond
	if timeout <= 0 {
		timeout = defaultDecisionTimeout
	}
	// A margin keeps this deadline earlier than the biome's, which started
	// before the offer was sent: a Confirm sent in the last moments could
	// otherwise arrive after the biome gave the machine away.
	deadline := receivedAt.Add(timeout - timeout/10)

	candidateID := uuid.NewString()
	decision, ok := n.askNode(ctx, candidateID, deadline)
	if !ok {
		if ctx.Err() != nil {
			return nil
		}
		return ses.decline(offer.GetOfferId(), "expired")
	}
	if !decision.Agree {
		return ses.decline(offer.GetOfferId(), "node declined")
	}
	if time.Now().After(deadline) {
		return ses.decline(offer.GetOfferId(), "expired")
	}
	// Keys and the birth leaf are made before Confirm, so a key failure can
	// still be answered with Decline instead of a confirmed install.
	files, err := n.childFiles(candidateID, offer.GetAddress())
	if err != nil {
		log.Printf("norn: %v", err)
		return ses.decline(offer.GetOfferId(), "child key")
	}
	if err := ses.confirm(offer.GetOfferId(), candidateID); err != nil {
		return err
	}
	// The biome puts this norn at the end of its queue after Confirm. While the
	// install runs the norn cannot answer offers, so it leaves the queue and
	// comes back when the install is done.
	if err := ses.pause(); err != nil {
		return err
	}

	// After Confirm the biome no longer follows the install: a failure is only
	// logged here, Chronicle sees what became of the node.
	if err := n.installOnMachine(ctx, offer.GetMachine(), offer.GetAddress(), candidateID, files); err != nil {
		log.Printf("norn: install on %s failed for candidate %s: %v", offer.GetMachine(), candidateID, err)
	} else {
		n.complete(ctx, candidateID, offer.GetAddress())
	}
	if !*ses.paused {
		return ses.ready()
	}
	return nil
}
