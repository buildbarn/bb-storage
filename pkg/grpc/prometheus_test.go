package grpc_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/internal/mock"
	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-prometheus"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestPrometheusServerMethodNames(t *testing.T) {
	ctrl, ctx := gomock.WithContext(t.Context(), t)
	metrics := grpc_prometheus.NewServerMetrics()

	t.Run("Unary", func(t *testing.T) {
		unary := metrics.UnaryServerInterceptor()
		unaryHandler := mock.NewMockUnaryHandler(ctrl)
		_, err := unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/Service/\xff"}, unaryHandler.Call)
		require.Equal(t, codes.InvalidArgument, status.Code(err))

		unaryHandler.EXPECT().Call(ctx, gomock.Any()).Return(nil, nil)
		_, err = unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/Service/Method"}, unaryHandler.Call)
		require.NoError(t, err)
	})

	t.Run("Stream", func(t *testing.T) {
		stream := metrics.StreamServerInterceptor()
		streamHandler := mock.NewMockStreamHandler(ctrl)
		ss := mock.NewMockServerStream(ctrl)
		ss.EXPECT().Context().Return(ctx).AnyTimes()
		err := stream(nil, ss, &grpc.StreamServerInfo{FullMethod: "/\xff/Method"}, streamHandler.Call)
		require.Equal(t, codes.InvalidArgument, status.Code(err))

		streamHandler.EXPECT().Call(nil, gomock.Any()).Return(nil)
		err = stream(nil, ss, &grpc.StreamServerInfo{FullMethod: "/Service/Method"}, streamHandler.Call)
		require.NoError(t, err)
	})
}
