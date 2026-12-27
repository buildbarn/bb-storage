package spanner_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/spanner"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

type bytesCoder struct{}

func (bytesCoder) Encode(val []byte, d digest.Digest) ([]byte, error) {
	if string(val) == "encode-error" {
		return nil, status.Error(codes.InvalidArgument, "Encode failed")
	}
	return val, nil
}

func (bytesCoder) Decode(data []byte, d digest.Digest) ([]byte, error) {
	if string(data) == "corrupt" {
		return nil, status.Error(codes.InvalidArgument, "Corrupt payload")
	}
	return data, nil
}

func TestIsValidTableName(t *testing.T) {
	for _, valid := range []string{"CS_Blobs", "CMS_Blobs", "AC_Blobs", "_blobs_1", "a"} {
		require.True(t, spanner.IsValidTableName(valid), "expected %q to be valid", valid)
	}
	for _, invalid := range []string{"", "1Blobs", "CS-Blobs", "CS Blobs", "CS_Blobs; DROP TABLE x", "db.CS_Blobs"} {
		require.False(t, spanner.IsValidTableName(invalid), "expected %q to be invalid", invalid)
	}

	_, err := spanner.NewSpannerTableClient(nil, "bad-name")
	testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, `Invalid Spanner table name "bad-name"`), err)
}

func TestSpannerBlobAccessGet(t *testing.T) {
	helloDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969", 5)
	helloKey := "1-185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969-5"
	emptyDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	emptyKey := "1-e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855-0"

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	expirationTime := 14 * 24 * time.Hour
	minimumRefreshInterval := 7 * 24 * time.Hour

	t.Run("HitFresh", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			tableClient.EXPECT().Get(ctx, helloKey).Return(now.Add(-time.Hour), []byte("Hello"), nil)
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Close()

			data, err := ba.Get(ctx, helloDigest)
			require.NoError(t, err)
			require.Equal(t, []byte("Hello"), data)
			return nil
		}))
	})

	t.Run("HitStaleTriggersRefresh", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			// Cancel the caller RPC context immediately after Get returns to
			// verify the async refresh uses a decoupled background context.
			rpcCtx, cancelRPC := context.WithCancel(ctx)
			refreshDone := make(chan struct{})

			tableClient.EXPECT().Get(rpcCtx, helloKey).Return(now.Add(-minimumRefreshInterval), []byte("Hello"), nil)
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().UpdateLastAccessTime(gomock.Any(), []string{helloKey}, now).DoAndReturn(
				func(refreshCtx context.Context, keys []string, ts time.Time) error {
					require.NoError(t, refreshCtx.Err())
					close(refreshDone)
					return nil
				},
			)
			tableClient.EXPECT().Close()

			data, err := ba.Get(rpcCtx, helloDigest)
			cancelRPC()
			require.NoError(t, err)
			require.Equal(t, []byte("Hello"), data)

			<-refreshDone
			return nil
		}))
	})

	t.Run("HitStaleRefreshErrorLogged", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			logDone := make(chan struct{})
			tableClient.EXPECT().Get(ctx, helloKey).Return(now.Add(-10*24*time.Hour), []byte("Hello"), nil)
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().UpdateLastAccessTime(gomock.Any(), []string{helloKey}, now).
				Return(status.Error(codes.Unavailable, "Spanner overloaded"))
			errorLogger.EXPECT().Log(gomock.Any()).Do(func(err error) {
				testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Failed to refresh LastAccessTime in Spanner: Spanner overloaded"), err)
				close(logDone)
			})
			tableClient.EXPECT().Close()

			data, err := ba.Get(ctx, helloDigest)
			require.NoError(t, err)
			require.Equal(t, []byte("Hello"), data)

			<-logDone
			return nil
		}))
	})

	t.Run("Expired", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			// Exact expiration boundary should be treated as expired.
			tableClient.EXPECT().Get(ctx, helloKey).Return(now.Add(-expirationTime), []byte("Hello"), nil)
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Close()

			_, err := ba.Get(ctx, helloDigest)
			testutil.RequireEqualStatus(t, status.Errorf(codes.NotFound, "Blob %#v has expired", helloKey), err)
			return nil
		}))
	})

	t.Run("NotFound", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			tableClient.EXPECT().Get(ctx, helloKey).Return(time.Time{}, nil, status.Error(codes.NotFound, "Blob not found"))
			tableClient.EXPECT().Close()

			_, err := ba.Get(ctx, helloDigest)
			testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "Blob not found"), err)
			return nil
		}))
	})

	t.Run("SpannerErrorPropagated", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			tableClient.EXPECT().Get(ctx, helloKey).Return(time.Time{}, nil, status.Error(codes.Unavailable, "Spanner down"))
			tableClient.EXPECT().Close()

			_, err := ba.Get(ctx, helloDigest)
			testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Spanner down"), err)
			return nil
		}))
	})

	t.Run("DecodeFailure", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			// Even though the row is stale, a decode failure must NOT trigger a refresh.
			tableClient.EXPECT().Get(ctx, helloKey).Return(now.Add(-10*24*time.Hour), []byte("corrupt"), nil)
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Close()

			_, err := ba.Get(ctx, helloDigest)
			testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "Blob did not decode when read: Corrupt payload"), err)
			return nil
		}))
	})

	t.Run("ZeroByteBlob", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			tableClient.EXPECT().Get(ctx, emptyKey).Return(now.Add(-time.Minute), []byte{}, nil)
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Close()

			data, err := ba.Get(ctx, emptyDigest)
			require.NoError(t, err)
			require.Empty(t, data)
			return nil
		}))
	})

	t.Run("KeyWithInstance", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			expectedKey := helloDigest.GetKey(digest.KeyWithInstance)
			tableClient.EXPECT().Get(ctx, expectedKey).Return(now.Add(-time.Minute), []byte("Hello"), nil)
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Close()

			data, err := ba.Get(ctx, helloDigest)
			require.NoError(t, err)
			require.Equal(t, []byte("Hello"), data)
			return nil
		}))
	})
}

func TestSpannerBlobAccessPut(t *testing.T) {
	helloDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969", 5)
	helloKey := "1-185f8db32271fe25f561a6fc938b2e264306ec304eda518007d1764826381969-5"
	emptyDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", 0)
	emptyKey := "1-e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855-0"

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	expirationTime := 14 * 24 * time.Hour
	minimumRefreshInterval := 7 * 24 * time.Hour

	t.Run("Valid", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Put(ctx, helloKey, now, []byte("Hello")).Return(nil)
			tableClient.EXPECT().Close()

			require.NoError(t, ba.Put(ctx, helloDigest, []byte("Hello")))
			return nil
		}))
	})

	t.Run("ZeroByteNilNormalizedToEmptySlice", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Put(ctx, emptyKey, now, gomock.Any()).DoAndReturn(
				func(ctx context.Context, key string, ts time.Time, data []byte) error {
					require.NotNil(t, data)
					require.Empty(t, data)
					return nil
				},
			)
			tableClient.EXPECT().Close()

			require.NoError(t, ba.Put(ctx, emptyDigest, nil))
			return nil
		}))
	})

	t.Run("ExactMaximumSizeAllowed", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			payload := make([]byte, spanner.MaximumBlobSizeBytes)
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Put(ctx, helloKey, now, payload).Return(nil)
			tableClient.EXPECT().Close()

			require.NoError(t, ba.Put(ctx, helloDigest, payload))
			return nil
		}))
	})

	t.Run("ExceedsMaximumSizeRejected", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			tableClient.EXPECT().Close()

			oversized := make([]byte, spanner.MaximumBlobSizeBytes+1)
			err := ba.Put(ctx, helloDigest, oversized)
			testutil.RequireEqualStatus(
				t,
				status.Errorf(
					codes.InvalidArgument,
					"Encoded blob size of %d bytes exceeds Cloud Spanner's maximum column size of %d bytes",
					spanner.MaximumBlobSizeBytes+1,
					spanner.MaximumBlobSizeBytes,
				),
				err,
			)
			return nil
		}))
	})

	t.Run("EncodeFailure", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			tableClient.EXPECT().Close()

			err := ba.Put(ctx, helloDigest, []byte("encode-error"))
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Encode failed"), err)
			return nil
		}))
	})

	t.Run("SpannerErrorPropagated", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				100,
			)

			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().Put(ctx, helloKey, now, []byte("Hello")).
				Return(status.Error(codes.DeadlineExceeded, "Write timed out"))
			tableClient.EXPECT().Close()

			err := ba.Put(ctx, helloDigest, []byte("Hello"))
			testutil.RequireEqualStatus(t, status.Error(codes.DeadlineExceeded, "Write timed out"), err)
			return nil
		}))
	})
}

func TestSpannerBlobAccessFindMissing(t *testing.T) {
	d1 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "1111111111111111111111111111111111111111111111111111111111111111", 1)
	d2 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "2222222222222222222222222222222222222222222222222222222222222222", 2)
	d3 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "3333333333333333333333333333333333333333333333333333333333333333", 3)
	d4 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "4444444444444444444444444444444444444444444444444444444444444444", 4)
	d5 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "5555555555555555555555555555555555555555555555555555555555555555", 5)

	k1 := d1.GetKey(digest.KeyWithoutInstance)
	k2 := d2.GetKey(digest.KeyWithoutInstance)
	k3 := d3.GetKey(digest.KeyWithoutInstance)
	k4 := d4.GetKey(digest.KeyWithoutInstance)
	k5 := d5.GetKey(digest.KeyWithoutInstance)

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	expirationTime := 14 * 24 * time.Hour
	minimumRefreshInterval := 7 * 24 * time.Hour

	t.Run("Empty", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				2,
			)

			tableClient.EXPECT().Close()

			missing, err := ba.FindMissing(ctx, digest.EmptySet)
			require.NoError(t, err)
			require.Equal(t, digest.EmptySet, missing)
			return nil
		}))
	})

	t.Run("BatchingAndMixedStates", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				2,
			)

			allDigests := digest.NewSetBuilder(5).Add(d1).Add(d2).Add(d3).Add(d4).Add(d5).Build()
			refreshBatch1Done := make(chan struct{})
			refreshBatch3Done := make(chan struct{})

			clock.EXPECT().Now().Return(now)

			// Batch 1: k1 is fresh, k2 is stale (needs refresh).
			tableClient.EXPECT().FindExisting(ctx, []string{k1, k2}).Return(map[string]time.Time{
				k1: now.Add(-time.Hour),
				k2: now.Add(-10 * 24 * time.Hour),
			}, nil)
			tableClient.EXPECT().UpdateLastAccessTime(gomock.Any(), []string{k2}, now).DoAndReturn(
				func(ctx context.Context, keys []string, ts time.Time) error {
					close(refreshBatch1Done)
					return nil
				},
			)

			// Batch 2: k3 is missing, k4 is expired (treated as missing, no refresh).
			tableClient.EXPECT().FindExisting(ctx, []string{k3, k4}).Return(map[string]time.Time{
				k4: now.Add(-15 * 24 * time.Hour),
			}, nil)

			// Batch 3: k5 is at exact minimumRefreshInterval boundary (valid + needs refresh).
			tableClient.EXPECT().FindExisting(ctx, []string{k5}).Return(map[string]time.Time{
				k5: now.Add(-minimumRefreshInterval),
			}, nil)
			tableClient.EXPECT().UpdateLastAccessTime(gomock.Any(), []string{k5}, now).DoAndReturn(
				func(ctx context.Context, keys []string, ts time.Time) error {
					close(refreshBatch3Done)
					return nil
				},
			)

			tableClient.EXPECT().Close()

			missing, err := ba.FindMissing(ctx, allDigests)
			require.NoError(t, err)
			require.Equal(t, digest.NewSetBuilder(2).Add(d3).Add(d4).Build(), missing)

			<-refreshBatch1Done
			<-refreshBatch3Done
			return nil
		}))
	})

	t.Run("DeduplicatesKeysAcrossInstances", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				10,
			)

			d1OtherInst := digest.MustNewDigest("other", remoteexecution.DigestFunction_SHA256, "1111111111111111111111111111111111111111111111111111111111111111", 1)
			digests := digest.NewSetBuilder(2).Add(d1).Add(d1OtherInst).Build()

			clock.EXPECT().Now().Return(now)
			// Only one unique key should be queried in Spanner.
			tableClient.EXPECT().FindExisting(ctx, []string{k1}).Return(map[string]time.Time{
				k1: now.Add(-time.Hour),
			}, nil)
			tableClient.EXPECT().Close()

			missing, err := ba.FindMissing(ctx, digests)
			require.NoError(t, err)
			require.Equal(t, digest.EmptySet, missing)
			return nil
		}))
	})

	t.Run("SpannerErrorPropagated", func(t *testing.T) {
		ctrl, ctx := gomock.WithContext(context.Background(), t)
		tableClient := mock.NewMockSpannerTableClient(ctrl)
		capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
		clock := mock.NewMockClock(ctrl)
		errorLogger := mock.NewMockErrorLogger(ctrl)

		require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			ba := spanner.NewSpannerBlobAccess(
				tableClient,
				bytesCoder{},
				digest.KeyWithoutInstance,
				capabilitiesProvider,
				clock,
				errorLogger,
				dependenciesGroup,
				expirationTime,
				minimumRefreshInterval,
				4,
				2,
			)

			digests := digest.NewSetBuilder(3).Add(d1).Add(d2).Add(d3).Build()
			clock.EXPECT().Now().Return(now)
			tableClient.EXPECT().FindExisting(ctx, []string{k1, k2}).Return(map[string]time.Time{
				k1: now.Add(-time.Hour),
			}, nil)
			tableClient.EXPECT().FindExisting(ctx, []string{k3}).Return(nil, status.Error(codes.Unavailable, "Spanner query failed"))
			tableClient.EXPECT().Close()

			_, err := ba.FindMissing(ctx, digests)
			testutil.RequireEqualStatus(t, status.Error(codes.Unavailable, "Spanner query failed"), err)
			return nil
		}))
	})
}

func TestSpannerBlobAccessRefreshConcurrencySaturation(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	tableClient := mock.NewMockSpannerTableClient(ctrl)
	capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
	clock := mock.NewMockClock(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)

	d1 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "1111111111111111111111111111111111111111111111111111111111111111", 5)
	d2 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "2222222222222222222222222222222222222222222222222222222222222222", 5)
	k1 := d1.GetKey(digest.KeyWithoutInstance)
	k2 := d2.GetKey(digest.KeyWithoutInstance)

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	expirationTime := 14 * 24 * time.Hour
	minimumRefreshInterval := 7 * 24 * time.Hour

	require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		ba := spanner.NewSpannerBlobAccess(
			tableClient,
			bytesCoder{},
			digest.KeyWithoutInstance,
			capabilitiesProvider,
			clock,
			errorLogger,
			dependenciesGroup,
			expirationTime,
			minimumRefreshInterval,
			1, // Only 1 concurrent refresh allowed.
			100,
		)

		firstRefreshStarted := make(chan struct{})
		releaseFirstRefresh := make(chan struct{})
		secondRefreshStarted := make(chan struct{})
		releaseSecondRefresh := make(chan struct{})

		// First stale Get occupies the sole refresh slot.
		tableClient.EXPECT().Get(ctx, k1).Return(now.Add(-10*24*time.Hour), []byte("first"), nil)
		clock.EXPECT().Now().Return(now)
		tableClient.EXPECT().UpdateLastAccessTime(gomock.Any(), []string{k1}, now).DoAndReturn(
			func(ctx context.Context, keys []string, ts time.Time) error {
				close(firstRefreshStarted)
				<-releaseFirstRefresh
				return nil
			},
		)

		// Second stale Get arrives while slot is occupied: refresh is dropped.
		tableClient.EXPECT().Get(ctx, k2).Return(now.Add(-10*24*time.Hour), []byte("second"), nil)
		clock.EXPECT().Now().Return(now)

		data, err := ba.Get(ctx, d1)
		require.NoError(t, err)
		require.Equal(t, []byte("first"), data)
		<-firstRefreshStarted

		// While the first refresh is blocked, this Get must succeed immediately
		// without calling UpdateLastAccessTime.
		data, err = ba.Get(ctx, d2)
		require.NoError(t, err)
		require.Equal(t, []byte("second"), data)

		// Unblock the first refresh, then verify the refresh slot becomes
		// available again once the first goroutine exits.
		tableClient.EXPECT().Get(ctx, k2).Return(now.Add(-10*24*time.Hour), []byte("second"), nil).AnyTimes()
		clock.EXPECT().Now().Return(now).AnyTimes()
		tableClient.EXPECT().UpdateLastAccessTime(gomock.Any(), []string{k2}, now).DoAndReturn(
			func(ctx context.Context, keys []string, ts time.Time) error {
				close(secondRefreshStarted)
				<-releaseSecondRefresh
				return nil
			},
		)
		tableClient.EXPECT().Close()

		close(releaseFirstRefresh)

		require.Eventually(t, func() bool {
			select {
			case <-secondRefreshStarted:
				return true
			default:
				data, err := ba.Get(ctx, d2)
				require.NoError(t, err)
				require.Equal(t, []byte("second"), data)
				select {
				case <-secondRefreshStarted:
					return true
				default:
					return false
				}
			}
		}, 5*time.Second, time.Millisecond)
		close(releaseSecondRefresh)
		return nil
	}))
}

func TestSpannerBlobAccessGracefulShutdownDrainsRefreshesBeforeClose(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	tableClient := mock.NewMockSpannerTableClient(ctrl)
	capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
	clock := mock.NewMockClock(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)

	d1 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "1111111111111111111111111111111111111111111111111111111111111111", 5)
	k1 := d1.GetKey(digest.KeyWithoutInstance)

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var refreshFinished atomic.Bool

	require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		ba := spanner.NewSpannerBlobAccess(
			tableClient,
			bytesCoder{},
			digest.KeyWithoutInstance,
			capabilitiesProvider,
			clock,
			errorLogger,
			dependenciesGroup,
			14*24*time.Hour,
			7*24*time.Hour,
			4,
			100,
		)

		refreshStarted := make(chan struct{})
		tableClient.EXPECT().Get(ctx, k1).Return(now.Add(-10*24*time.Hour), []byte("Hello"), nil)
		clock.EXPECT().Now().Return(now)
		tableClient.EXPECT().UpdateLastAccessTime(gomock.Any(), []string{k1}, now).DoAndReturn(
			func(refreshCtx context.Context, keys []string, ts time.Time) error {
				close(refreshStarted)
				// Wait until graceful shutdown cancels refreshCtx.
				<-refreshCtx.Done()
				refreshFinished.Store(true)
				return refreshCtx.Err()
			},
		)
		tableClient.EXPECT().Close().Do(func() {
			// Close MUST only be called after the in-flight refresh finished.
			require.True(t, refreshFinished.Load())
		})

		data, err := ba.Get(ctx, d1)
		require.NoError(t, err)
		require.Equal(t, []byte("Hello"), data)
		<-refreshStarted

		// Returning here cancels dependenciesGroup, triggering shutdown.
		return nil
	}))
	require.True(t, refreshFinished.Load())
}

func TestSpannerBlobAccessPrefetchAndCapabilities(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)
	tableClient := mock.NewMockSpannerTableClient(ctrl)
	capabilitiesProvider := mock.NewMockCapabilitiesProvider(ctrl)
	clock := mock.NewMockClock(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)

	d1 := digest.MustNewDigest("example", remoteexecution.DigestFunction_SHA256, "1111111111111111111111111111111111111111111111111111111111111111", 5)
	instanceName := util.Must(digest.NewInstanceName("example"))
	expectedCaps := &remoteexecution.ServerCapabilities{
		CacheCapabilities: &remoteexecution.CacheCapabilities{
			SplitBlobSupport:  true,
			SpliceBlobSupport: true,
		},
	}

	require.NoError(t, program.RunLocal(ctx, func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
		ba := spanner.NewSpannerBlobAccess(
			tableClient,
			bytesCoder{},
			digest.KeyWithoutInstance,
			capabilitiesProvider,
			clock,
			errorLogger,
			dependenciesGroup,
			14*24*time.Hour,
			7*24*time.Hour,
			4,
			100,
		)

		capabilitiesProvider.EXPECT().GetCapabilities(ctx, instanceName).Return(expectedCaps, nil)
		tableClient.EXPECT().Close()

		require.NoError(t, ba.Prefetch(ctx, digest.NewSetBuilder(1).Add(d1).Build()))

		caps, err := ba.GetCapabilities(ctx, instanceName)
		require.NoError(t, err)
		require.Equal(t, expectedCaps, caps)
		return nil
	}))
}
