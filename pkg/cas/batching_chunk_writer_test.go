package cas_test

import (
	"context"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func newTestChunk(data string) (digest.Digest, *chunk.Chunk) {
	c := chunk.NewChunk([]byte(data))
	return c.ComputeDigest(digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)), c
}

func TestBatchingChunkWriterBatchesFindMissing(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)

	d0, c0 := newTestChunk("Hello")
	d1, c1 := newTestChunk("World")
	d2, c2 := newTestChunk("Buildbarn")

	// Only missing chunks are stored. The duplicate of the first
	// chunk is not checked again.
	chunkStorage.EXPECT().FindMissing(gomock.Any(), digest.NewSetBuilder(2).Add(d0).Add(d1).Build()).Return(d1.ToSingletonSet(), nil)
	chunkStorage.EXPECT().Put(gomock.Any(), d1, c1).Return(nil)
	chunkStorage.EXPECT().FindMissing(gomock.Any(), d2.ToSingletonSet()).Return(d2.ToSingletonSet(), nil)
	chunkStorage.EXPECT().Put(gomock.Any(), d2, c2).Return(nil)

	session := cas.NewBatchingChunkWriter(chunkStorage, 16, 4, 2).StartWriteSession(ctx)
	require.NoError(t, session.Write(d0, c0))
	require.NoError(t, session.Write(d1, c1))
	require.NoError(t, session.Write(d0, c0))
	require.NoError(t, session.Write(d2, c2))
	require.NoError(t, session.Flush())
}

func TestBatchingChunkWriterDispatchesBatchWhenBufferIsFull(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)

	d0, c0 := newTestChunk("Hello")
	d1, c1 := newTestChunk("World")
	d2, c2 := newTestChunk("Again")

	// Only two chunks may be buffered. Writing the third chunk must
	// cause the partially filled batch to be stored, instead of
	// blocking indefinitely.
	gomock.InOrder(
		chunkStorage.EXPECT().FindMissing(gomock.Any(), digest.NewSetBuilder(2).Add(d0).Add(d1).Build()).Return(digest.EmptySet, nil),
		chunkStorage.EXPECT().FindMissing(gomock.Any(), d2.ToSingletonSet()).Return(digest.EmptySet, nil),
	)

	session := cas.NewBatchingChunkWriter(chunkStorage, 2, 4, 10).StartWriteSession(ctx)
	require.NoError(t, session.Write(d0, c0))
	require.NoError(t, session.Write(d1, c1))
	require.NoError(t, session.Write(d2, c2))
	require.NoError(t, session.Flush())
}

func TestBatchingChunkWriterPropagatesChunkStorageErrors(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)

	t.Run("FindMissing", func(t *testing.T) {
		d, c := newTestChunk("Hello")
		chunkStorage.EXPECT().FindMissing(gomock.Any(), d.ToSingletonSet()).Return(digest.EmptySet, status.Error(codes.Internal, "Network on fire"))

		session := cas.NewBatchingChunkWriter(chunkStorage, 16, 4, 1).StartWriteSession(ctx)
		require.NoError(t, session.Write(d, c))
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Network on fire"), session.Flush())
	})

	t.Run("Put", func(t *testing.T) {
		d, c := newTestChunk("Hello")
		chunkStorage.EXPECT().FindMissing(gomock.Any(), d.ToSingletonSet()).Return(d.ToSingletonSet(), nil)
		chunkStorage.EXPECT().Put(gomock.Any(), d, c).Return(status.Error(codes.Internal, "Disk on fire"))

		session := cas.NewBatchingChunkWriter(chunkStorage, 16, 4, 1).StartWriteSession(ctx)
		require.NoError(t, session.Write(d, c))
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to save chunk: Disk on fire"), session.Flush())
	})
}
