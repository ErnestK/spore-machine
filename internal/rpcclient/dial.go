// Package rpcclient dials another node's NodeService.
//
// Uses insecure gRPC transport: transport encryption is not implemented yet
// (accepted risk; messages that matter are signed).
package rpcclient

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"sporemachine/internal/sporepb"
)

func Dial(addr string) (sporepb.NodeServiceClient, *grpc.ClientConn, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	return sporepb.NewNodeServiceClient(conn), conn, nil
}
