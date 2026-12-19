package grpc_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// newCountingClientFactory returns a client factory whose clients count
// their connection attempts, and dial an address on which nothing
// listens, so that every attempt fails.
func newCountingClientFactory(t *testing.T) (bb_grpc.ClientFactory, string, *atomic.Int64, func() *grpc.ClientConn) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())

	var attempts atomic.Int64
	var conn *grpc.ClientConn
	dialer := func(ctx context.Context, target string, opts ...grpc.DialOption) (grpc.ClientConnInterface, error) {
		c, err := grpc.NewClient(target, opts...)
		conn = c
		return c, err
	}
	countingDialer := grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
		attempts.Add(1)
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	})
	return bb_grpc.NewBaseClientFactory(dialer, []grpc.DialOption{countingDialer}, nil, nil), address, &attempts, func() *grpc.ClientConn { return conn }
}

func TestBaseClientFactoryMaximumReconnectDelay(t *testing.T) {
	t.Run("NotPositive", func(t *testing.T) {
		clientFactory, address, _, _ := newCountingClientFactory(t)
		for _, delay := range []*durationpb.Duration{{}, {Seconds: -1}} {
			_, err := clientFactory.NewClientFromConfiguration(&configuration.ClientConfiguration{
				Address:               address,
				MaximumReconnectDelay: delay,
			}, nil)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum reconnect delay must be positive"), err)
		}
	})

	// Count the attempts to dial a server that is away for 3
	// seconds. grpc-go's default backoff waits 1 second, then 1.6
	// seconds, so it makes 3 attempts at most. A maximum reconnect
	// delay of 100 milliseconds makes about 30.
	countAttempts := func(t *testing.T, config *configuration.ClientConfiguration) int64 {
		clientFactory, address, attempts, conn := newCountingClientFactory(t)
		config.Address = address
		_, err := clientFactory.NewClientFromConfiguration(config, nil)
		require.NoError(t, err)
		defer conn().Close()
		conn().Connect()
		time.Sleep(3 * time.Second)
		return attempts.Load()
	}

	t.Run("Default", func(t *testing.T) {
		require.LessOrEqual(t, countAttempts(t, &configuration.ClientConfiguration{}), int64(4))
	})

	t.Run("Lowered", func(t *testing.T) {
		require.GreaterOrEqual(t, countAttempts(t, &configuration.ClientConfiguration{
			MaximumReconnectDelay: &durationpb.Duration{Nanos: 100_000_000},
		}), int64(10))
	})
}
