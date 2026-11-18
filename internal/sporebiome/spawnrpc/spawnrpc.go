// Package spawnrpc is the gRPC server norns connect to. gRPC starts one
// handler goroutine per norn stream; it only turns network messages into
// calls on the scheduler and back. It keeps no queue and decides nothing.
// There is no authentication: the biome is a test tool (structure/d2/5.1_sporebiome.md).
package spawnrpc

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	"sporemachine/internal/sporebiome/scheduler"
	"sporemachine/internal/sporepb"
)

type server struct {
	sporepb.UnimplementedSpawnServer
	base   context.Context // lives as long as the biome, unlike a stream's context
	sched  *scheduler.Scheduler
	nextID atomic.Uint64
}

// Serve accepts norn connections on lis until ctx is done.
func Serve(ctx context.Context, lis net.Listener, sched *scheduler.Scheduler) error {
	// Keepalive pings find a norn whose machine vanished without closing the
	// stream, so it does not stay in the queue for ever.
	grpcServer := grpc.NewServer(grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}))
	sporepb.RegisterSpawnServer(grpcServer, &server{base: ctx, sched: sched})
	go func() {
		<-ctx.Done()
		grpcServer.Stop()
	}()
	return grpcServer.Serve(lis)
}

// Queue is the handler of one norn's stream.
func (s *server) Queue(stream sporepb.Spawn_QueueServer) error {
	id := s.nextID.Add(1)
	s.sched.Attach(s.base, &scheduler.Norn{ID: id, Send: stream.Send})
	// The scheduler removes the norn from the queue when the stream ends.
	defer s.sched.Detach(s.base, id)

	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch body := msg.GetBody().(type) {
		case *sporepb.NornMessage_Ready:
			s.sched.Ready(s.base, id, body.Ready.GetRequesterMachine())
		case *sporepb.NornMessage_Pause:
			s.sched.Pause(s.base, id)
		case *sporepb.NornMessage_Confirm:
			s.sched.Confirm(s.base, id, body.Confirm.GetOfferId())
		case *sporepb.NornMessage_Decline:
			s.sched.Decline(s.base, id, body.Decline.GetOfferId(), body.Decline.GetReason())
		}
	}
}
