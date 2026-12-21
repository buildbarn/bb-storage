package mirrored_test

import (
	"context"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/mirrored"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

type observingReadBalancingStrategy struct {
	backend      mirrored.Backend
	observations [][2]time.Duration
}

func (s *observingReadBalancingStrategy) ChooseBackend(ctx context.Context) mirrored.Backend {
	return s.backend
}

func (s *observingReadBalancingStrategy) ObserveFindMissing(backendA, backendB time.Duration) {
	s.observations = append(s.observations, [2]time.Duration{backendA, backendB})
}

func TestMirroredBlobAccessGet(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	backendA := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	backendB := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	replicatorAToB := mock.NewMockBlobReplicator[*chunk.Chunk](ctrl)
	replicatorBToA := mock.NewMockBlobReplicator[*chunk.Chunk](ctrl)
	blobDigest := digest.MustNewDigest("default", remoteexecution.DigestFunction_SHA256, "64ec88ca00b268e5ba1a35678a1b5316d212f4f366b2477232534a8aeca37f3c", 11)

	t.Run("Success", func(t *testing.T) {
		// Requests should alternate between backends to spread
		// the load between backends equally.
		gomock.InOrder(
			backendA.EXPECT().Get(ctx, blobDigest).Return(chunk.NewChunk([]byte("Hello world")), nil),
			backendB.EXPECT().Get(ctx, blobDigest).Return(chunk.NewChunk([]byte("Hello world")), nil),
			backendA.EXPECT().Get(ctx, blobDigest).Return(chunk.NewChunk([]byte("Hello world")), nil),
		)

		blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, mirrored.NewRoundRobinReadBalancingStrategy(), clock.SystemClock)
		for i := 0; i < 3; i++ {
			chunk, err := blobAccess.Get(ctx, blobDigest)
			require.NoError(t, err)
			data := chunk.GetBytes()
			require.Equal(t, []byte("Hello world"), data)
		}
	})

	t.Run("NotFoundBoth", func(t *testing.T) {
		// Simulate the case where a blob is not present in both
		// backends. It will try to synchronize the blob from
		// backend B to backend A, but this will fail.
		gomock.InOrder(
			backendA.EXPECT().Get(ctx, blobDigest).Return(nil, status.Error(codes.NotFound, "Blob not found")),
			replicatorBToA.EXPECT().ReplicateSingle(ctx, blobDigest).Return(nil, status.Error(codes.NotFound, "Blob not found")),
		)

		blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, mirrored.NewRoundRobinReadBalancingStrategy(), clock.SystemClock)
		_, err := blobAccess.Get(ctx, blobDigest)
		testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "Blob not found"), err)
	})

	t.Run("RepairSuccess", func(t *testing.T) {
		// The blob is only present in the second backend. It
		// will get synchronized into the first, and then fetched again.
		gomock.InOrder(
			backendA.EXPECT().Get(ctx, blobDigest).Return(nil, status.Error(codes.NotFound, "Blob not found")),
			replicatorBToA.EXPECT().ReplicateSingle(ctx, blobDigest).Return(chunk.NewChunk([]byte("Hello world")), nil),
		)

		blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, mirrored.NewRoundRobinReadBalancingStrategy(), clock.SystemClock)
		chunk, err := blobAccess.Get(ctx, blobDigest)
		require.NoError(t, err)
		data := chunk.GetBytes()
		require.Equal(t, []byte("Hello world"), data)
	})

	t.Run("ErrorBackendA", func(t *testing.T) {
		backendA.EXPECT().Get(ctx, blobDigest).Return(nil, status.Error(codes.Internal, "Server on fire"))

		// In case of fatal errors, the name of the backend
		// should be prepended.
		blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, mirrored.NewRoundRobinReadBalancingStrategy(), clock.SystemClock)
		_, err := blobAccess.Get(ctx, blobDigest)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Backend A: Server on fire"), err)
	})

	t.Run("ErrorBackendB", func(t *testing.T) {
		backendA.EXPECT().Get(ctx, blobDigest).Return(nil, status.Error(codes.NotFound, "Blob not found"))
		replicatorBToA.EXPECT().ReplicateSingle(ctx, blobDigest).Return(nil, status.Error(codes.Internal, "Server on fire"))

		blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, mirrored.NewRoundRobinReadBalancingStrategy(), clock.SystemClock)
		_, err := blobAccess.Get(ctx, blobDigest)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Backend B: Server on fire"), err) // Note: Adjust this prefix if your mirrored BlobAccess adds a different string!
	})

	t.Run("OnlyBackendB", func(t *testing.T) {
		gomock.InOrder(
			backendB.EXPECT().Get(ctx, blobDigest).Return(chunk.NewChunk([]byte("Hello world")), nil),
			backendB.EXPECT().Get(ctx, blobDigest).Return(nil, status.Error(codes.NotFound, "Blob not found")),
			replicatorAToB.EXPECT().ReplicateSingle(ctx, blobDigest).Return(chunk.NewChunk([]byte("Hello world")), nil),
		)

		blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, &observingReadBalancingStrategy{backend: mirrored.BackendB}, clock.SystemClock)
		for i := 0; i < 2; i++ {
			chunk, err := blobAccess.Get(ctx, blobDigest)
			require.NoError(t, err)
			require.Equal(t, []byte("Hello world"), chunk.GetBytes())
		}
	})
}

func TestMirroredBlobAccessPut(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	backendA := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	backendB := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	replicatorAToB := mock.NewMockBlobReplicator[*chunk.Chunk](ctrl)
	replicatorBToA := mock.NewMockBlobReplicator[*chunk.Chunk](ctrl)
	blobDigest := digest.MustNewDigest("default", remoteexecution.DigestFunction_SHA256, "64ec88ca00b268e5ba1a35678a1b5316d212f4f366b2477232534a8aeca37f3c", 11)
	blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, mirrored.NewRoundRobinReadBalancingStrategy(), clock.SystemClock)

	t.Run("Success", func(t *testing.T) {
		backendA.EXPECT().Put(gomock.Any(), blobDigest, gomock.Any()).DoAndReturn(
			func(ctx context.Context, digest digest.Digest, c *chunk.Chunk) error {
				data := c.GetBytes()
				require.Equal(t, []byte("Hello world"), data)
				return nil
			},
		)
		backendB.EXPECT().Put(gomock.Any(), blobDigest, gomock.Any()).DoAndReturn(
			func(ctx context.Context, digest digest.Digest, c *chunk.Chunk) error {
				data := c.GetBytes()
				require.Equal(t, []byte("Hello world"), data)
				return nil
			},
		)

		require.NoError(t, blobAccess.Put(ctx, blobDigest, chunk.NewChunk([]byte("Hello world"))))
	})

	t.Run("ErrorBackendA", func(t *testing.T) {
		backendA.EXPECT().Put(gomock.Any(), blobDigest, gomock.Any()).Return(status.Error(codes.Internal, "Server on fire"))
		backendB.EXPECT().Put(gomock.Any(), blobDigest, gomock.Any()).Return(nil)

		testutil.RequireEqualStatus(
			t,
			status.Error(codes.Internal, "Backend A: Server on fire"),
			blobAccess.Put(ctx, blobDigest, chunk.NewChunk([]byte("Hello world"))),
		)
	})

	t.Run("ErrorBackendB", func(t *testing.T) {
		backendA.EXPECT().Put(gomock.Any(), blobDigest, gomock.Any()).Return(nil)
		backendB.EXPECT().Put(gomock.Any(), blobDigest, gomock.Any()).Return(status.Error(codes.Internal, "Server on fire"))

		testutil.RequireEqualStatus(
			t,
			status.Error(codes.Internal, "Backend B: Server on fire"),
			blobAccess.Put(ctx, blobDigest, chunk.NewChunk([]byte("Hello world"))),
		)
	})
}

func TestMirroredBlobAccessFindMissing(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	backendA := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	backendB := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	replicatorAToB := mock.NewMockBlobReplicator[*chunk.Chunk](ctrl)
	replicatorBToA := mock.NewMockBlobReplicator[*chunk.Chunk](ctrl)
	digestNone := digest.MustNewDigest("default", remoteexecution.DigestFunction_SHA256, "64ec88ca00b268e5ba1a35678a1b5316d212f4f366b2477232534a8aeca37f3c", 11)
	digestA := digest.MustNewDigest("default", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	digestB := digest.MustNewDigest("default", remoteexecution.DigestFunction_SHA256, "522b44d647b6989f60302ef755c277e508d5bcc38f05e139906ebdb03a5b19f2", 9)
	digestBoth := digest.MustNewDigest("default", remoteexecution.DigestFunction_SHA256, "9c6079651d4062b6811f93061cb6a768a60e51d714bddffee99b1173c6580580", 5)
	allDigests := digest.NewSetBuilder(0).Add(digestNone).Add(digestA).Add(digestB).Add(digestBoth).Build()
	onlyOnA := digestA.ToSingletonSet()
	onlyOnB := digestB.ToSingletonSet()
	missingFromA := digest.NewSetBuilder(0).Add(digestNone).Add(digestB).Build()
	missingFromB := digest.NewSetBuilder(0).Add(digestNone).Add(digestA).Build()
	readBalancing := &observingReadBalancingStrategy{}
	blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, readBalancing, clock.SystemClock)

	t.Run("Success", func(t *testing.T) {
		// Listings of both backends should be requested.
		backendA.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromA, nil)
		backendB.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromB, nil)

		// Blobs missing in one backend, but present in the
		// other should be exchanged.
		replicatorAToB.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnA).Return(nil)
		replicatorBToA.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnB).Return(nil)

		// The intersection of missing blobs in the backends
		// should be returned.
		missing, err := blobAccess.FindMissing(ctx, allDigests)
		require.NoError(t, err)
		require.Equal(t, digestNone.ToSingletonSet(), missing)
		require.Len(t, readBalancing.observations, 1)
	})

	t.Run("FindMissingErrorBackendA", func(t *testing.T) {
		readBalancing.observations = nil
		backendA.EXPECT().FindMissing(gomock.Any(), allDigests).Return(digest.EmptySet, status.Error(codes.Internal, "Server on fire"))
		backendB.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromB, nil)

		_, err := blobAccess.FindMissing(ctx, allDigests)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Backend A: Server on fire"), err)
		require.Empty(t, readBalancing.observations)
	})

	t.Run("FindMissingErrorBackendB", func(t *testing.T) {
		readBalancing.observations = nil
		backendA.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromA, nil)
		backendB.EXPECT().FindMissing(gomock.Any(), allDigests).Return(digest.EmptySet, status.Error(codes.Internal, "Server on fire"))

		_, err := blobAccess.FindMissing(ctx, allDigests)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Backend B: Server on fire"), err)
		require.Empty(t, readBalancing.observations)
	})

	t.Run("ObserveFindMissing", func(t *testing.T) {
		clock := mock.NewMockClock(ctrl)
		readBalancing := &observingReadBalancingStrategy{}
		blobAccess := mirrored.NewMirroredBlobAccess(backendA, backendB, replicatorAToB, replicatorBToA, readBalancing, clock)

		backendBDone := make(chan struct{})
		gomock.InOrder(
			clock.EXPECT().Now().Return(time.Unix(1000, 0)),
			clock.EXPECT().Now().DoAndReturn(func() time.Time {
				close(backendBDone)
				return time.Unix(1000, int64(time.Millisecond))
			}),
			clock.EXPECT().Now().Return(time.Unix(1000, int64(3*time.Millisecond))),
		)
		backendA.EXPECT().FindMissing(gomock.Any(), allDigests).DoAndReturn(func(ctx context.Context, digests digest.Set) (digest.Set, error) {
			<-backendBDone
			return missingFromA, nil
		})
		backendB.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromB, nil)
		replicatorAToB.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnA).Return(nil)
		replicatorBToA.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnB).Return(nil)

		missing, err := blobAccess.FindMissing(ctx, allDigests)
		require.NoError(t, err)
		require.Equal(t, digestNone.ToSingletonSet(), missing)
		require.Equal(t, [][2]time.Duration{{3 * time.Millisecond, time.Millisecond}}, readBalancing.observations)
	})

	t.Run("ReplicateErrorAToB", func(t *testing.T) {
		backendA.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromA, nil)
		backendB.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromB, nil)

		replicatorAToB.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnA).Return(status.Error(codes.Internal, "Server on fire"))
		replicatorBToA.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnB).Return(nil)

		_, err := blobAccess.FindMissing(ctx, allDigests)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to synchronize from backend A to backend B: Server on fire"), err)
	})

	t.Run("ReplicateErrorBToA", func(t *testing.T) {
		backendA.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromA, nil)
		backendB.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromB, nil)

		replicatorAToB.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnA).Return(nil)
		replicatorBToA.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnB).Return(status.Error(codes.Internal, "Server on fire"))

		_, err := blobAccess.FindMissing(ctx, allDigests)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Failed to synchronize from backend B to backend A: Server on fire"), err)
	})

	t.Run("InconsistentBackendA", func(t *testing.T) {
		backendA.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromA, nil)
		backendB.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromB, nil)

		replicatorAToB.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnA).Return(status.Error(codes.NotFound, "Object e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 not found"))
		replicatorBToA.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnB)

		_, err := blobAccess.FindMissing(ctx, allDigests)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Backend A returned inconsistent results while synchronizing: Object e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 not found"), err)
	})

	t.Run("InconsistentBackendB", func(t *testing.T) {
		backendA.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromA, nil)
		backendB.EXPECT().FindMissing(gomock.Any(), allDigests).Return(missingFromB, nil)

		replicatorAToB.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnA)
		replicatorBToA.EXPECT().ReplicateMultiple(gomock.Any(), onlyOnB).Return(status.Error(codes.NotFound, "Object 522b44d647b6989f60302ef755c277e508d5bcc38f05e139906ebdb03a5b19f2 not found"))

		_, err := blobAccess.FindMissing(ctx, allDigests)
		testutil.RequireEqualStatus(t, status.Error(codes.Internal, "Backend B returned inconsistent results while synchronizing: Object 522b44d647b6989f60302ef755c277e508d5bcc38f05e139906ebdb03a5b19f2 not found"), err)
	})
}
