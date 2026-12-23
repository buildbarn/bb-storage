package grpc_test

import (
	"context"
	"testing"

	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type requestMetadataTestServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (ss requestMetadataTestServerStream) Context() context.Context { return ss.ctx }

func TestRequestMetadataForwarding(t *testing.T) {
	const key = "build.bazel.remote.execution.v2.requestmetadata-bin"
	for _, stream := range []bool{false, true} {
		name := "Unary"
		if stream {
			name = "Stream"
		}
		t.Run(name, func(t *testing.T) {
			var first context.Context
			for _, incoming := range []string{"action-one", "", "action-two"} {
				outgoing := metadata.Pairs("other-header", "retained")
				ctx := metadata.NewOutgoingContext(context.Background(), outgoing)
				if incoming != "" {
					ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(key, incoming, "authorization", "do-not-copy"))
				}
				check := func(ctx context.Context) {
					md, _ := metadata.FromOutgoingContext(ctx)
					require.Equal(t, []string{"retained"}, md.Get("other-header"))
					require.Empty(t, md.Get("authorization"))
					if incoming == "" {
						require.Empty(t, md.Get(key))
					} else {
						require.Equal(t, []string{incoming}, md.Get(key))
					}
					require.Empty(t, outgoing.Get(key))
					if first == nil {
						first = ctx
					}
				}
				if stream {
					require.NoError(t, bb_grpc.RequestMetadataTracingStreamInterceptor(nil, requestMetadataTestServerStream{ctx: ctx}, &grpc.StreamServerInfo{}, func(_ interface{}, ss grpc.ServerStream) error { check(ss.Context()); return nil }))
				} else {
					_, err := bb_grpc.RequestMetadataTracingUnaryInterceptor(ctx, nil, &grpc.UnaryServerInfo{}, func(ctx context.Context, _ interface{}) (interface{}, error) { check(ctx); return nil, nil })
					require.NoError(t, err)
				}
			}
			md, _ := metadata.FromOutgoingContext(first)
			require.Equal(t, []string{"action-one"}, md.Get(key))
		})
	}
	t.Run("ExplicitOutgoingMetadata", func(t *testing.T) {
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(key, "incoming"))
		ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(key, "explicit"))
		_, err := bb_grpc.RequestMetadataTracingUnaryInterceptor(ctx, nil, &grpc.UnaryServerInfo{}, func(ctx context.Context, _ interface{}) (interface{}, error) {
			md, _ := metadata.FromOutgoingContext(ctx)
			require.Equal(t, []string{"explicit"}, md.Get(key))
			return nil, nil
		})
		require.NoError(t, err)
	})
}
