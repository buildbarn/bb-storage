package blobstore_test

import (
	"context"
	"testing"
	"testing/synctest"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestPutConcurrencyLimitingBlobAccessConfiguration(t *testing.T) {
	base := mock.NewMockBlobAccess[[]byte](gomock.NewController(t))
	_, err := blobstore.NewPutConcurrencyLimitingBlobAccess(base, -1, "cas")
	testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum concurrent Put operations must not be negative"), err)
	unlimited, err := blobstore.NewPutConcurrencyLimitingBlobAccess(base, 0, "cas")
	require.NoError(t, err)
	require.Same(t, base, unlimited)
}

func TestPutConcurrencyLimitingBlobAccessAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := mock.NewMockBlobAccess[[]byte](gomock.NewController(t))
		ba, err := blobstore.NewPutConcurrencyLimitingBlobAccess(base, 2, "cas")
		require.NoError(t, err)
		d := digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, "185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969", 5)
		data := []byte("Hello")
		release := make(chan struct{})
		base.EXPECT().Put(gomock.Any(), d, data).DoAndReturn(func(context.Context, digest.Digest, []byte) error {
			<-release
			return nil
		}).Times(2)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 2)
		for range 2 {
			go func() { done <- ba.Put(ctx, d, data) }()
		}
		synctest.Wait()
		for range 32 {
			require.Equal(t, codes.ResourceExhausted, status.Code(ba.Put(context.Background(), d, data)))
		}
		cancel()
		require.Equal(t, codes.Canceled, status.Code(ba.Put(ctx, d, data)))
		// Cancellation must not free a permit while the backend is still running.
		require.Equal(t, codes.ResourceExhausted, status.Code(ba.Put(context.Background(), d, data)))
		close(release)
		for range 2 {
			require.NoError(t, <-done)
		}
		base.EXPECT().Put(gomock.Any(), d, data).Return(nil)
		require.NoError(t, ba.Put(context.Background(), d, data))
	})
}

func TestPutConcurrencyLimitingBlobAccessBackendError(t *testing.T) {
	base := mock.NewMockBlobAccess[[]byte](gomock.NewController(t))
	ba, err := blobstore.NewPutConcurrencyLimitingBlobAccess(base, 1, "cas")
	require.NoError(t, err)
	ctx := context.Background()
	d := digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, "185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969", 5)
	wantErr := status.Error(codes.Internal, "Write failed")
	base.EXPECT().Put(ctx, d, []byte("Hello")).Return(wantErr)
	testutil.RequireEqualStatus(t, wantErr, ba.Put(ctx, d, []byte("Hello")))
	base.EXPECT().Put(ctx, d, []byte("Hello")).Return(nil)
	require.NoError(t, ba.Put(ctx, d, []byte("Hello")))
}

func TestPutConcurrencyLimitingBlobAccessPassThrough(t *testing.T) {
	base := mock.NewMockBlobAccess[[]byte](gomock.NewController(t))
	ba, err := blobstore.NewPutConcurrencyLimitingBlobAccess(base, 1, "cas")
	require.NoError(t, err)
	ctx := context.Background()
	d := digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, "185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969", 5)
	base.EXPECT().Get(ctx, d).Return([]byte("Hello"), nil)
	value, err := ba.Get(ctx, d)
	require.NoError(t, err)
	require.Equal(t, []byte("Hello"), value)
	base.EXPECT().FindMissing(ctx, d.ToSingletonSet()).Return(digest.EmptySet, nil)
	missing, err := ba.FindMissing(ctx, d.ToSingletonSet())
	require.NoError(t, err)
	require.Equal(t, digest.EmptySet, missing)
	base.EXPECT().Prefetch(ctx, d.ToSingletonSet()).Return(nil)
	require.NoError(t, ba.Prefetch(ctx, d.ToSingletonSet()))
}
