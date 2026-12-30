package grpc

import (
	"google.golang.org/grpc"
)

// ClientDialer is a function type that corresponds with the prototype
// of grpc.NewClient(). It can be used to override the dialer function
// that is invoked by BaseClientFactory.
//
// While grpc.NewClient() returns a *grpc.ClientConn, this function
// type returns grpc.ClientConnInterface to make it possible to wrap
// gRPC client connections.
type ClientDialer func(target string, opts ...grpc.DialOption) (grpc.ClientConnInterface, error)

// BaseClientDialer is a ClientDialer that simply calls gRPC's
// NewClient() function.
func BaseClientDialer(target string, opts ...grpc.DialOption) (grpc.ClientConnInterface, error) {
	return grpc.NewClient(target, opts...)
}
