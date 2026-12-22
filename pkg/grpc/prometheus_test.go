package grpc_test

import (
	"io"
	"strings"
	"testing"

	"github.com/buildbarn/bb-storage/internal/mock"
	grpc_prometheus "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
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
		for _, method := range []string{"/Service/\xff", "/Service/Method"} {
			unaryHandler.EXPECT().Call(ctx, gomock.Any()).Return(nil, nil)
			_, err := unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, unaryHandler.Call)
			require.NoError(t, err)
		}
	})

	t.Run("Stream", func(t *testing.T) {
		stream := metrics.StreamServerInterceptor()
		streamHandler := mock.NewMockStreamHandler(ctrl)
		ss := mock.NewMockServerStream(ctrl)
		ss.EXPECT().Context().Return(ctx).AnyTimes()
		for _, method := range []string{"/\xff/Method", "/Service/Method"} {
			streamHandler.EXPECT().Call(nil, gomock.Any()).Return(nil)
			err := stream(nil, ss, &grpc.StreamServerInfo{FullMethod: method}, streamHandler.Call)
			require.NoError(t, err)
		}
	})
}

func TestPrometheusClientStreamCompletion(t *testing.T) {
	ctrl, ctx := gomock.WithContext(t.Context(), t)
	metrics := grpc_prometheus.NewClientMetrics()
	intercept := metrics.StreamClientInterceptor()
	newStream := func(desc *grpc.StreamDesc) (*mock.MockClientStream, grpc.ClientStream) {
		t.Helper()
		base := mock.NewMockClientStream(ctrl)
		streamer := mock.NewMockStreamer(ctrl)
		streamer.EXPECT().Call(ctx, desc, nil, "/Service/Method").Return(base, nil)
		stream, err := intercept(ctx, desc, nil, "/Service/Method", streamer.Call)
		require.NoError(t, err)
		return base, stream
	}

	// Reading past the end of a stream should only count one completion.
	base, stream := newStream(&grpc.StreamDesc{ServerStreams: true})
	base.EXPECT().RecvMsg(nil).Return(io.EOF).Times(2)
	require.ErrorIs(t, stream.RecvMsg(nil), io.EOF)
	require.ErrorIs(t, stream.RecvMsg(nil), io.EOF)

	// A client-streaming call completes on the first response.
	base, stream = newStream(&grpc.StreamDesc{ClientStreams: true})
	base.EXPECT().RecvMsg(nil).Return(nil)
	require.NoError(t, stream.RecvMsg(nil))

	// A failed CloseSend completes the call even if RecvMsg isn't called.
	base, stream = newStream(&grpc.StreamDesc{ClientStreams: true, ServerStreams: true})
	err := status.Error(codes.Unavailable, "Connection closed")
	base.EXPECT().CloseSend().Return(err)
	require.Equal(t, err, stream.CloseSend())

	require.NoError(t, testutil.CollectAndCompare(metrics, strings.NewReader(`
# HELP grpc_client_handled_total Total number of RPCs completed by the client, regardless of success or failure.
# TYPE grpc_client_handled_total counter
grpc_client_handled_total{grpc_code="OK",grpc_method="Method",grpc_service="Service",grpc_type="server_stream"} 1
grpc_client_handled_total{grpc_code="OK",grpc_method="Method",grpc_service="Service",grpc_type="client_stream"} 1
grpc_client_handled_total{grpc_code="Unavailable",grpc_method="Method",grpc_service="Service",grpc_type="bidi_stream"} 1
`), "grpc_client_handled_total"))
}
