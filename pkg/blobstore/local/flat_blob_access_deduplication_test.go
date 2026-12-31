package local_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func newRefreshDeduplicationStore(t *testing.T, copyBlob func(int) error) (blobstore.BlobAccess[[]byte], []digest.Digest, *atomic.Int32) {
	ctrl := gomock.NewController(t)
	keys := mock.NewMockKeyLocationMap(ctrl)
	resolver := mock.NewMockBlockReferenceResolver(ctrl)
	blobs := mock.NewMockLocationBlobMap(ctrl)
	locations := map[local.Key]local.Location{}
	digests := make([]digest.Digest, 2)
	for i := range digests {
		digests[i] = digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, fmt.Sprintf("%064x", i+1), 5)
		locations[local.NewKeyFromString(digests[i].GetKey(digest.KeyWithoutInstance))] = local.Location{BlockIndex: i + 1, SizeBytes: 5}
	}
	keys.EXPECT().Get(gomock.Any(), resolver).DoAndReturn(func(key local.Key, _ local.BlockReferenceResolver) (local.Location, error) {
		return locations[key], nil
	}).AnyTimes()
	keys.EXPECT().Put(gomock.Any(), gomock.Any(), resolver).DoAndReturn(func(key local.Key, location local.Location, _ local.BlockReferenceResolver) error {
		locations[key] = location
		return nil
	}).AnyTimes()
	blobs.EXPECT().Get(gomock.Any()).DoAndReturn(func(location local.Location) (local.LocationBlobGetter, bool) {
		return func(digest.Digest) ([]byte, local.IntegrityErrorCallback, error) {
			return []byte("Hello"), func() {}, nil
		}, location.BlockIndex < 10
	}).AnyTimes()
	copies := &atomic.Int32{}
	blobs.EXPECT().Put(int64(5)).DoAndReturn(func(int64) (local.LocationBlobPutWriter, error) {
		return func([]byte) local.LocationBlobPutFinalizer {
			n := int(copies.Add(1))
			err := copyBlob(n)
			return func() (local.Location, error) {
				return local.Location{BlockIndex: 10 + n, SizeBytes: 5}, err
			}
		}, nil
	}).AnyTimes()
	return local.NewFlatBlobAccess(keys, resolver, blobs, digest.KeyWithoutInstance, &sync.RWMutex{}, "cas", nil, byteCoder{}), digests, copies
}

func TestFlatBlobAccessDeduplicatesConcurrentGetRefreshes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		ba, digests, copies := newRefreshDeduplicationStore(t, func(int) error { <-release; return nil })
		done := make(chan error, 32)
		for range 32 {
			go func() {
				_, err := ba.Get(context.Background(), digests[0])
				done <- err
			}()
		}
		synctest.Wait()
		concurrentCopies := copies.Load()
		close(release)
		for range 32 {
			require.NoError(t, <-done)
		}
		require.EqualValues(t, 1, concurrentCopies)
		require.EqualValues(t, 1, copies.Load())
	})
}

func TestFlatBlobAccessDeduplicatesGetAndFindMissingRefreshes(t *testing.T) {
	for _, findMissingFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("FindMissingFirst=%t", findMissingFirst), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				ba, digests, copies := newRefreshDeduplicationStore(t, func(int) error { <-release; return nil })
				run := func(findMissing bool) error {
					if findMissing {
						_, err := ba.FindMissing(context.Background(), digests[0].ToSingletonSet())
						return err
					}
					_, err := ba.Get(context.Background(), digests[0])
					return err
				}
				done := make(chan error, 2)
				go func() { done <- run(findMissingFirst) }()
				synctest.Wait()
				go func() { done <- run(!findMissingFirst) }()
				synctest.Wait()
				concurrentCopies := copies.Load()
				close(release)
				for range 2 {
					require.NoError(t, <-done)
				}
				require.EqualValues(t, 1, concurrentCopies)
				require.EqualValues(t, 1, copies.Load())
			})
		})
	}
}

func TestFlatBlobAccessRefreshFollowerCanCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		ba, digests, copies := newRefreshDeduplicationStore(t, func(int) error { <-release; return nil })
		leader := make(chan error, 1)
		go func() { _, err := ba.Get(context.Background(), digests[0]); leader <- err }()
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		follower := make(chan error, 1)
		go func() { _, err := ba.Get(ctx, digests[0]); follower <- err }()
		synctest.Wait()
		cancel()
		err := <-follower
		close(release)
		require.NoError(t, <-leader)
		require.Equal(t, codes.Canceled, status.Code(err))
		require.EqualValues(t, 1, copies.Load())
	})
}

func TestFlatBlobAccessDifferentBlobsRefreshIndependently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		ba, digests, copies := newRefreshDeduplicationStore(t, func(int) error { <-release; return nil })
		done := make(chan error, 2)
		for _, d := range digests {
			go func() { _, err := ba.Get(context.Background(), d); done <- err }()
		}
		synctest.Wait()
		concurrentCopies := copies.Load()
		close(release)
		for range 2 {
			require.NoError(t, <-done)
		}
		require.EqualValues(t, 2, concurrentCopies)
	})
}

func TestFlatBlobAccessFailedRefreshReleasesOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ba, digests, copies := newRefreshDeduplicationStore(t, func(n int) error {
			if n == 1 {
				return status.Error(codes.Internal, "Refresh copy failed")
			}
			return nil
		})
		_, err := ba.Get(context.Background(), digests[0])
		require.Equal(t, codes.Internal, status.Code(err))
		value, err := ba.Get(context.Background(), digests[0])
		require.NoError(t, err)
		require.Equal(t, []byte("Hello"), value)
		require.EqualValues(t, 2, copies.Load())
	})
}
