package spawnrpc

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"sporemachine/internal/sporebiome/machines"
	"sporemachine/internal/sporebiome/scenario"
	"sporemachine/internal/sporebiome/scheduler"
	"sporemachine/internal/sporepb"
)

type noDocker struct{}

func (noDocker) StopMachine(context.Context, string) error        { return nil }
func (noDocker) Connect(context.Context, string, string) error    { return nil }
func (noDocker) Disconnect(context.Context, string, string) error { return nil }

// scenario YAML: machines east-1 and east-2 are free, west-1 is the first one.
func yamlFor(free int, every, timeout string) string {
	var b strings.Builder
	b.WriteString("name: t\nseed: 3\n")
	b.WriteString("spawning: {every: " + every + ", decision_timeout: " + timeout + "}\n")
	b.WriteString("machines:\n")
	b.WriteString("  - {group: east, zone: a1, count: " + string(rune('0'+free)) + ", class: mid}\n")
	b.WriteString("  - {group: west, zone: a2, count: 1, class: mid, first: true}\n")
	return b.String()
}

// startBiome runs a real scheduler and a real spawnrpc server on localhost.
func startBiome(t *testing.T, yaml string) (addr string, list *machines.List, stop func()) {
	t.Helper()
	sc, err := scenario.Parse(strings.NewReader(yaml))
	if err != nil {
		t.Fatal(err)
	}
	list = machines.New(sc.Specs())
	sched := scheduler.New(scheduler.Config{Scenario: sc, Machines: list, Docker: noDocker{}, NodePort: 7000, CommonNet: "c"})
	ctx, cancel := context.WithCancel(context.Background())
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = Serve(ctx, lis, sched) }()
	go func() { defer wg.Done(); sched.Run(ctx) }()
	return lis.Addr().String(), list, func() { cancel(); wg.Wait(); sched.Wait() }
}

type client struct {
	t      *testing.T
	stream sporepb.Spawn_QueueClient
	cancel context.CancelFunc
	offers chan *sporepb.Offer
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := sporepb.NewSpawnClient(conn).Queue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c := &client{t: t, stream: stream, cancel: cancel, offers: make(chan *sporepb.Offer, 32)}
	t.Cleanup(func() { cancel(); conn.Close() })
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				return
			}
			if o := msg.GetOffer(); o != nil {
				c.offers <- o
			}
		}
	}()
	return c
}

func (c *client) ready(host string) {
	c.t.Helper()
	if err := c.stream.Send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Ready{Ready: &sporepb.Ready{RequesterMachine: host}}}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) send(m *sporepb.NornMessage) {
	c.t.Helper()
	if err := c.stream.Send(m); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) confirm(offerID string) {
	c.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Confirm{Confirm: &sporepb.Confirm{OfferId: offerID, NodeUuid: "u"}}})
}

func (c *client) next(within time.Duration) *sporepb.Offer {
	select {
	case o := <-c.offers:
		return o
	case <-time.After(within):
		return nil
	}
}

func TestServeAcceptsAStreamAndClosesCleanly(t *testing.T) {
	addr, _, stop := startBiome(t, yamlFor(1, "1s-2s", "5s"))
	c := dial(t, addr)
	c.ready("host-1")
	if err := c.stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	stop() // the server and the scheduler must stop without hanging
}

func TestReadyReceivesOfferAndConfirmGivesMachineOnce(t *testing.T) {
	addr, _, stop := startBiome(t, yamlFor(2, "5ms-10ms", "5s"))
	defer stop()
	c := dial(t, addr)
	c.ready("host-1")

	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		o := c.next(3 * time.Second)
		if o == nil {
			t.Fatalf("offer %d never arrived", i+1)
		}
		if seen[o.GetMachine()] {
			t.Fatalf("machine %s was offered twice", o.GetMachine())
		}
		seen[o.GetMachine()] = true
		if o.GetMachine() == "west-1" {
			t.Fatal("the first machine was offered")
		}
		c.confirm(o.GetOfferId())
	}
	// Both free machines are given now: nothing more is offered.
	if o := c.next(300 * time.Millisecond); o != nil {
		t.Errorf("offer %v after all machines were given", o)
	}
}

// Messages that make no sense must not break the server or the queue.
func TestGarbageMessagesDoNotBreakServer(t *testing.T) {
	addr, _, stop := startBiome(t, yamlFor(2, "5ms-10ms", "5s"))
	defer stop()
	bad := dial(t, addr)
	bad.send(&sporepb.NornMessage{}) // empty oneof
	bad.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Confirm{Confirm: &sporepb.Confirm{OfferId: "o-never"}}})
	bad.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Decline{Decline: &sporepb.Decline{OfferId: "o-never", Reason: "x"}}})
	bad.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Pause{Pause: &sporepb.Pause{}}})
	bad.send(&sporepb.NornMessage{Body: &sporepb.NornMessage_Pause{Pause: &sporepb.Pause{}}})
	bad.ready("host-bad")
	bad.ready("host-bad") // twice in a row

	// A normal norn still gets served, and the bad one is queued at most once:
	// two free machines, two offers in total across both.
	good := dial(t, addr)
	good.ready("host-good")
	total := 0
	deadline := time.After(2 * time.Second)
	for total < 2 {
		select {
		case o := <-bad.offers:
			bad.confirm(o.GetOfferId())
			total++
		case o := <-good.offers:
			good.confirm(o.GetOfferId())
			total++
		case <-deadline:
			t.Fatalf("only %d offers were made", total)
		}
	}
	time.Sleep(200 * time.Millisecond)
	for _, c := range []*client{bad, good} {
		if o := c.next(10 * time.Millisecond); o != nil {
			t.Errorf("an extra offer %v: a norn was queued twice or a machine given twice", o)
		}
	}
}

func TestClosedStreamFreesTheOpenOfferAtOnce(t *testing.T) {
	// One free machine and a long timeout: only the closing of the stream can free it quickly.
	addr, _, stop := startBiome(t, yamlFor(1, "5ms-10ms", "30s"))
	defer stop()
	a := dial(t, addr)
	a.ready("host-a")
	o := a.next(3 * time.Second)
	if o == nil {
		t.Fatal("norn A got no offer")
	}
	b := dial(t, addr)
	b.ready("host-b")
	a.cancel() // the stream of A breaks with its offer open

	o2 := b.next(3 * time.Second)
	if o2 == nil {
		t.Fatal("the machine of the closed stream was not offered to B within 3s (timeout is 30s)")
	}
	if o2.GetMachine() != o.GetMachine() {
		t.Errorf("B was offered %s, want the freed %s", o2.GetMachine(), o.GetMachine())
	}
}

func TestReadyFromTheSameMachineReplacesTheOlderStream(t *testing.T) {
	addr, _, stop := startBiome(t, yamlFor(1, "5ms-10ms", "5s"))
	defer stop()
	old := dial(t, addr)
	old.ready("host-x")
	fresh := dial(t, addr)
	fresh.ready("host-x") // the norn reconnected; the old stream is a dead one

	o := fresh.next(3 * time.Second)
	if o == nil {
		t.Fatal("the new stream got no offer")
	}
	if got := old.next(200 * time.Millisecond); got != nil {
		t.Errorf("the replaced stream still got an offer: %v", got)
	}
}

func TestAnAnswerFromAnotherNornDoesNotCountAsTheirs(t *testing.T) {
	// A short timeout: if B's Confirm were honoured the machine would be given for good.
	addr, list, stop := startBiome(t, yamlFor(1, "5ms-10ms", "300ms"))
	a := dial(t, addr)
	a.ready("host-a")
	o := a.next(3 * time.Second)
	if o == nil {
		t.Fatal("norn A got no offer")
	}
	b := dial(t, addr)
	b.confirm(o.GetOfferId()) // B was not offered this machine
	// A does not answer: the offer times out and the same machine is offered again.
	if again := a.next(3 * time.Second); again == nil || again.GetMachine() != o.GetMachine() {
		t.Errorf("after the timeout the machine was not offered again (got %v); a foreign Confirm gave it away", again)
	}
	stop()
	if m := list.Get(o.GetMachine()); m.Given {
		t.Error("a Confirm from a norn that had no offer marked the machine given")
	}
}
