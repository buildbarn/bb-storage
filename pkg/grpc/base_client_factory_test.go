package grpc_test

import (
	"context"
	"errors"
	"net"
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
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestBaseClientFactoryConnectionBackoff(t *testing.T) {
	t.Run("Invalid", func(t *testing.T) {
		_, err := bb_grpc.NewBaseClientFactory(bb_grpc.BaseClientDialer, nil, nil, nil).NewClientFromConfiguration(
			&configuration.ClientConfiguration{
				Address: "example.com:1234",
				ConnectionBackoff: &configuration.ClientConnectionBackoffConfiguration{
					BaseDelay: &durationpb.Duration{},
				},
			},
			/* group = */ nil,
		)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Failed to create connection backoff configuration: Base delay is 0s, while it must be positive"), err)
	})

	t.Run("Success", func(t *testing.T) {
		// Let all attempts to connect fail. With gRPC's default
		// backoff, it would take more than a minute before ten
		// attempts are made.
		attempts := make(chan struct{}, 10)
		client, err := bb_grpc.NewBaseClientFactory(
			bb_grpc.BaseClientDialer,
			[]grpc.DialOption{
				grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
					select {
					case attempts <- struct{}{}:
					default:
					}
					return nil, errors.New("connection refused")
				}),
			},
			nil,
			nil,
		).NewClientFromConfiguration(
			&configuration.ClientConfiguration{
				Address: "example.com:1234",
				ConnectionBackoff: &configuration.ClientConnectionBackoffConfiguration{
					BaseDelay: durationpb.New(time.Millisecond),
					MaxDelay:  durationpb.New(10 * time.Millisecond),
				},
			},
			/* group = */ nil,
		)
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- client.Invoke(ctx, "/service/method", &emptypb.Empty{}, &emptypb.Empty{}, grpc.WaitForReady(true))
		}()
		for range 10 {
			select {
			case <-attempts:
			case <-ctx.Done():
				t.Fatal("Client did not attempt to reconnect in time")
			}
		}
		cancel()
		require.Error(t, <-done)
	})
}
