package local_test

import (
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestOldCurrentNewLocationBlobMapAllocationPattern(t *testing.T) {
	ctrl := gomock.NewController(t)

	blockList := mock.NewMockBlockList(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	locationBlobMap := local.NewOldCurrentNewLocationBlobMap(
		blockList,
		local.NewImmutableBlockListGrowthPolicy(
			/* currentBlocksCount = */ 4,
			/* newBlocksCount = */ 4,
		),
		errorLogger,
		"cas",
		/* blockSizeBytes = */ 16,
		/* oldBlocksCount = */ 2,
		/* newBlocksCount = */ 4,
		/* initialBlocks = */ make([]local.InitialBlockInfo, 10),
	)

	// After starting up, there should be a uniform distribution on
	// the "current" blocks and an inverse exponential distribution
	// on the "new" blocks. No data should be placed in the "old"
	// blocks.
	allocationAttemptsPerBlock := []int{0, 0, 16, 16, 16, 16, 8, 4, 2, 1}
	for i := 0; i < 10; i++ {
		for blockIndex, allocationAttempts := range allocationAttemptsPerBlock {
			for attempt := 0; attempt < allocationAttempts; attempt++ {
				// We should always see a HasSpace()
				// call on block 2, as that is used to
				// determine whether a block rotation
				// needs to be performed.
				blockList.EXPECT().HasSpace(2, int64(5)).Return(true)

				// Ingest the data. Simply assume blocks
				// are infinitely big as part of this test.
				blockList.EXPECT().HasSpace(blockIndex, int64(5)).Return(true)
				blockListPutWriter := mock.NewMockBlockListPutWriter(ctrl)
				blockList.EXPECT().Put(blockIndex, int64(5)).Return(blockListPutWriter.Call)
				blockListPutFinalizer := mock.NewMockBlockListPutFinalizer(ctrl)

				blockListPutWriter.EXPECT().Call([]byte("Hello")).Return(blockListPutFinalizer.Call)
				blockListPutFinalizer.EXPECT().Call().Return(int64(123), nil)

				// Perform the Put() operation.
				locationBlobPutWriter, err := locationBlobMap.Put(5)
				require.NoError(t, err)
				location, err := locationBlobPutWriter([]byte("Hello"))()
				require.NoError(t, err)
				require.Equal(t, local.Location{
					BlockIndex:  blockIndex,
					OffsetBytes: 123,
					SizeBytes:   5,
				}, location)
			}
		}
	}
}

func TestOldCurrentNewLocationBlobMapGrowsMutableBlockList(t *testing.T) {
	ctrl := gomock.NewController(t)

	blockList := mock.NewMockBlockList(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	locationBlobMap := local.NewOldCurrentNewLocationBlobMap(
		blockList,
		local.NewMutableBlockListGrowthPolicy(
			/* currentBlocksCount = */ 4,
		),
		errorLogger,
		"ac",
		/* blockSizeBytes = */ 16,
		/* oldBlocksCount = */ 3,
		/* newBlocksCount = */ 1,
		/* initialBlocks = */ make([]local.InitialBlockInfo, 2),
	)

	// After starting up, the "new", "current" and "old" block lists
	// should grow up to the requested capacity.
	putBlob := func() {
		blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
		blockListPutWriter := mock.NewMockBlockListPutWriter(ctrl)
		blockList.EXPECT().Put(gomock.Any(), int64(5)).Return(blockListPutWriter.Call)
		blockListPutFinalizer := mock.NewMockBlockListPutFinalizer(ctrl)

		blockListPutWriter.EXPECT().Call([]byte("Hello")).Return(blockListPutFinalizer.Call)
		blockListPutFinalizer.EXPECT().Call().Return(int64(123), nil)

		// Perform the Put() operation.
		locationBlobPutWriter, err := locationBlobMap.Put(5)
		require.NoError(t, err)
		_, err = locationBlobPutWriter([]byte("Hello"))()
		require.NoError(t, err)
	}
	locationInOldestBlock := local.Location{
		BlockIndex:  0,
		OffsetBytes: 10,
		SizeBytes:   5,
	}

	// Starting state is old=0, current=1, new=1. Add 3 more "current".
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(false).Times(3)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	blockList.EXPECT().PushBack().Times(3)
	putBlob()
	_, needsRefresh := locationBlobMap.Get(locationInOldestBlock)
	// blockIndex 0 is not in "old".
	require.False(t, needsRefresh)

	// State is old=0, current=4, new=1. Move 1 block to "old".
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(false)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	blockList.EXPECT().PushBack()
	putBlob()
	_, needsRefresh = locationBlobMap.Get(locationInOldestBlock)
	// blockIndex 0 is in "old", needs refresh.
	require.True(t, needsRefresh)

	// State is old=1, current=4, new=1. Create another 2 "old" blocks.
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(false).Times(2)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	blockList.EXPECT().PushBack().Times(2)
	putBlob()

	// State is old=3, current=4, new=1. Rotate.
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(false)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	blockList.EXPECT().PushBack()
	blockList.EXPECT().PopFront()
	putBlob()
}

func TestOldCurrentNewLocationBlobMapGrowsImmutableBlockList(t *testing.T) {
	ctrl := gomock.NewController(t)

	blockList := mock.NewMockBlockList(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	locationBlobMap := local.NewOldCurrentNewLocationBlobMap(
		blockList,
		local.NewImmutableBlockListGrowthPolicy(
			/* currentBlocksCount = */ 4,
			/* newBlocksCount = */ 2,
		),
		errorLogger,
		"cas",
		/* blockSizeBytes = */ 16,
		/* oldBlocksCount = */ 3,
		/* newBlocksCount = */ 2,
		/* initialBlocks = */ make([]local.InitialBlockInfo, 1),
	)

	// After starting up, the "new", "current" and "old" block lists
	// should grow up to the requested capacity.
	putBlob := func() {
		blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
		blockListPutWriter := mock.NewMockBlockListPutWriter(ctrl)
		blockList.EXPECT().Put(gomock.Any(), int64(5)).Return(blockListPutWriter.Call)
		blockListPutFinalizer := mock.NewMockBlockListPutFinalizer(ctrl)

		blockListPutWriter.EXPECT().Call([]byte("Hello")).Return(blockListPutFinalizer.Call)
		blockListPutFinalizer.EXPECT().Call().Return(int64(123), nil)

		// Perform the Put() operation.
		locationBlobPutWriter, err := locationBlobMap.Put(5)
		require.NoError(t, err)
		_, err = locationBlobPutWriter([]byte("Hello"))()
		require.NoError(t, err)
	}
	locationInOldestBlock := local.Location{
		BlockIndex:  0,
		OffsetBytes: 10,
		SizeBytes:   5,
	}

	// Starting state is old=0, current=0, new=1. Expand when starting to write.
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	blockList.EXPECT().PushBack().Times(5)
	putBlob()
	_, needsRefresh := locationBlobMap.Get(locationInOldestBlock)
	// blockIndex 0 is not in "old".
	require.False(t, needsRefresh)

	// State is old=0, current=0 new=6. Move 4 of the new blocks to "current".
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(false).Times(4)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	putBlob()
	_, needsRefresh = locationBlobMap.Get(locationInOldestBlock)
	// blockIndex 0 is not in "old".
	require.False(t, needsRefresh)

	// State is old=0, current=4, new=2. Move 1 block to "old".
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(false)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	blockList.EXPECT().PushBack()
	putBlob()
	_, needsRefresh = locationBlobMap.Get(locationInOldestBlock)
	// blockIndex 0 is in "old", needs refresh.
	require.True(t, needsRefresh)

	// State is old=1, current=4, new=2. Create another 2 "old" blocks.
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(false).Times(2)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	blockList.EXPECT().PushBack().Times(2)
	putBlob()

	// State is old=3, current=4, new=2. Rotate.
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(false)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true)
	blockList.EXPECT().PushBack()
	blockList.EXPECT().PopFront()
	putBlob()
}

func TestOldCurrentNewLocationBlobMapDataCorruption(t *testing.T) {
	ctrl := gomock.NewController(t)

	blockList := mock.NewMockBlockList(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	locationBlobMap := local.NewOldCurrentNewLocationBlobMap(
		blockList,
		local.NewImmutableBlockListGrowthPolicy(
			/* currentBlocksCount = */ 4,
			/* newBlocksCount = */ 4,
		),
		errorLogger,
		"cas",
		/* blockSizeBytes = */ 16,
		/* oldBlocksCount = */ 2,
		/* newBlocksCount = */ 4,
		/* initialBlocks = */ make([]local.InitialBlockInfo, 10),
	)

	// Perform a Get() call against block 2. Since LocationBlobMap now returns
	// eager representations and relies on FlatBlobAccess to do the validation,
	// we just return invalid bytes here and manually execute the callback to
	// test the resulting cleanup logic.
	helloDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)
	blockList.EXPECT().Get(2, helloDigest, int64(10), int64(5)).Return([]byte("xyzzy"), nil)
	errorLogger.EXPECT().Log(status.Error(codes.Internal, "Releasing 3 blocks due to a data integrity error"))

	locationBlobGetter, needsRefresh := locationBlobMap.Get(local.Location{
		BlockIndex:  2,
		OffsetBytes: 10,
		SizeBytes:   5,
	})
	require.False(t, needsRefresh)

	data, integrityCallback, err := locationBlobGetter(helloDigest)
	require.NoError(t, err)
	require.Equal(t, []byte("xyzzy"), data)

	// Manually invoke the callback to trigger the data integrity handling
	integrityCallback()

	// Get() is not capable of releasing blocks immediately due to
	// locking constraints. Still, we should make sure that further
	// reads don't end up getting sent to these blocks.
	// BlockReferenceToBlockIndex() should hide the results returned
	// by the underlying BlockList.
	blockList.EXPECT().BlockReferenceToBlockIndex(local.BlockReference{
		EpochID:        72,
		BlocksFromLast: 7,
	}).Return(2, uint64(0xb8e12b9fbe428eba), true)

	_, _, found := locationBlobMap.BlockReferenceToBlockIndex(local.BlockReference{
		EpochID:        72,
		BlocksFromLast: 7,
	})
	require.False(t, found)

	// BlockReferences for indices for which no data corruption has
	// been reported, should remain valid.
	blockList.EXPECT().BlockReferenceToBlockIndex(local.BlockReference{
		EpochID:        72,
		BlocksFromLast: 6,
	}).Return(3, uint64(0xb8e12b9fbe428eba), true)

	blockIndex, hashSeed, found := locationBlobMap.BlockReferenceToBlockIndex(local.BlockReference{
		EpochID:        72,
		BlocksFromLast: 6,
	})
	require.True(t, found)
	require.Equal(t, 3, blockIndex)
	require.Equal(t, uint64(0xb8e12b9fbe428eba), hashSeed)

	// The next time Put() is called, we should first see that all
	// three corrupted blocks are released. One block should be
	// created, so that we continue the desired minimum number of
	// blocks.
	blockList.EXPECT().PopFront().Times(3)
	blockList.EXPECT().PushBack()

	blockList.EXPECT().HasSpace(0, int64(5)).Return(true).Times(2)
	blockListPutWriter := mock.NewMockBlockListPutWriter(ctrl)
	blockList.EXPECT().Put(0, int64(5)).Return(blockListPutWriter.Call)
	blockListPutFinalizer := mock.NewMockBlockListPutFinalizer(ctrl)

	blockListPutWriter.EXPECT().Call([]byte("broken")).Return(blockListPutFinalizer.Call)
	blockListPutFinalizer.EXPECT().Call().Return(int64(0), status.Error(codes.Unknown, "Client hung up"))

	locationBlobPutWriter, err := locationBlobMap.Put(5)
	require.NoError(t, err)
	_, err = locationBlobPutWriter([]byte("broken"))()
	testutil.RequireEqualStatus(t, status.Error(codes.Unknown, "Client hung up"), err)
}

func TestOldCurrentNewLocationBlobMapDataCorruptionInAllBlocks(t *testing.T) {
	ctrl := gomock.NewController(t)

	blockList := mock.NewMockBlockList(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	locationBlobMap := local.NewOldCurrentNewLocationBlobMap(
		blockList,
		local.NewImmutableBlockListGrowthPolicy(
			/* currentBlocksCount = */ 4,
			/* newBlocksCount = */ 4,
		),
		errorLogger,
		"cas",
		/* blockSizeBytes = */ 16,
		/* oldBlocksCount = */ 2,
		/* newBlocksCount = */ 4,
		/* initialBlocks = */ make([]local.InitialBlockInfo, 10),
	)

	// Perform a Get() call against the new block 9. Similarly to above,
	// manually trigger the integrity callback.
	helloDigest := digest.MustNewDigest("example", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)
	blockList.EXPECT().Get(9, helloDigest, int64(10), int64(5)).Return([]byte("xyzzy"), nil)
	errorLogger.EXPECT().Log(status.Error(codes.Internal, "Releasing 10 blocks due to a data integrity error"))

	locationBlobGetter, needsRefresh := locationBlobMap.Get(local.Location{
		BlockIndex:  9,
		OffsetBytes: 10,
		SizeBytes:   5,
	})
	require.False(t, needsRefresh)

	data, integrityCallback, err := locationBlobGetter(helloDigest)
	require.NoError(t, err)
	require.Equal(t, []byte("xyzzy"), data)

	// Manually invoke the callback to trigger the data integrity handling
	integrityCallback()

	// Get() is not capable of releasing blocks immediately due to
	// locking constraints. Still, we should make sure that further
	// reads don't end up getting sent to these blocks.
	// BlockReferenceToBlockIndex() should hide the results returned
	// by the underlying BlockList.
	blockList.EXPECT().BlockReferenceToBlockIndex(local.BlockReference{
		EpochID:        72,
		BlocksFromLast: 7,
	}).Return(0, uint64(0xb8e12b9fbe428eba), true)

	_, _, found := locationBlobMap.BlockReferenceToBlockIndex(local.BlockReference{
		EpochID:        72,
		BlocksFromLast: 7,
	})
	require.False(t, found)

	// The next time Put() is called, we should first see that all
	// the (corrupted) blocks are released. Eight blocks should be
	// created, so that we continue the desired minimum number of
	// blocks.
	blockList.EXPECT().PopFront().Times(10)
	blockList.EXPECT().PushBack().Times(8)

	blockList.EXPECT().HasSpace(0, int64(5)).Return(true).Times(2)
	blockListPutWriter := mock.NewMockBlockListPutWriter(ctrl)
	blockList.EXPECT().Put(0, int64(5)).Return(blockListPutWriter.Call)
	blockListPutFinalizer := mock.NewMockBlockListPutFinalizer(ctrl)

	blockListPutWriter.EXPECT().Call([]byte("broken")).Return(blockListPutFinalizer.Call)
	blockListPutFinalizer.EXPECT().Call().Return(int64(0), status.Error(codes.Unknown, "Client hung up"))

	locationBlobPutWriter, err := locationBlobMap.Put(5)
	require.NoError(t, err)
	_, err = locationBlobPutWriter([]byte("broken"))()
	testutil.RequireEqualStatus(t, status.Error(codes.Unknown, "Client hung up"), err)
}

func getLastRemovedOldBlockInsertionTime(t *testing.T, storageType string) float64 {
	metricFamilies, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, metricFamily := range metricFamilies {
		if metricFamily.GetName() != "buildbarn_blobstore_old_current_new_location_blob_map_last_removed_old_block_insertion_time_seconds" {
			continue
		}
		for _, metric := range metricFamily.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "storage_type" && label.GetValue() == storageType {
					return metric.GetGauge().GetValue()
				}
			}
		}
	}
	require.FailNow(t, "Metric not found", "storage_type=%#v", storageType)
	return 0
}

func TestOldCurrentNewLocationBlobMapInitialBlocksInsertionTime(t *testing.T) {
	ctrl := gomock.NewController(t)

	// Restore eight blocks with known creation times. Four of these
	// become "new" blocks, while the remaining four become "old".
	// As only two "old" blocks are desired, two of them will be
	// released during the next Put().
	initialBlocks := make([]local.InitialBlockInfo, 0, 8)
	for i := 0; i < 8; i++ {
		initialBlocks = append(initialBlocks, local.InitialBlockInfo{
			CreationTime: time.Unix(1001+int64(i), 0),
		})
	}

	blockList := mock.NewMockBlockList(ctrl)
	errorLogger := mock.NewMockErrorLogger(ctrl)
	locationBlobMap := local.NewOldCurrentNewLocationBlobMap(
		blockList,
		local.NewImmutableBlockListGrowthPolicy(
			/* currentBlocksCount = */ 2,
			/* newBlocksCount = */ 2,
		),
		errorLogger,
		"initial_blocks_insertion_time",
		/* blockSizeBytes = */ 16,
		/* oldBlocksCount = */ 2,
		/* newBlocksCount = */ 2,
		initialBlocks,
	)

	// Each "old" block was inserted into "old" at the time the block
	// four positions after it was created. Prior to removing any
	// blocks, the insertion time of the oldest "old" block should be
	// reported.
	require.Equal(t, float64(1005), getLastRemovedOldBlockInsertionTime(t, "initial_blocks_insertion_time"))

	// The next Put() should release the two excessive "old" blocks.
	blockList.EXPECT().PopFront().Times(2)
	blockList.EXPECT().HasSpace(gomock.Any(), int64(5)).Return(true).AnyTimes()
	blockListPutWriter := mock.NewMockBlockListPutWriter(ctrl)
	blockList.EXPECT().Put(gomock.Any(), int64(5)).Return(blockListPutWriter.Call)

	_, err := locationBlobMap.Put(5)
	require.NoError(t, err)
	require.Equal(t, float64(1006), getLastRemovedOldBlockInsertionTime(t, "initial_blocks_insertion_time"))
}

func TestOldCurrentNewLocationBlobMapNoInitialOldBlocksInsertionTime(t *testing.T) {
	ctrl := gomock.NewController(t)

	// Without any "old" blocks, the current time should be
	// reported, as there is no information on retention.
	before := float64(time.Now().Unix())
	local.NewOldCurrentNewLocationBlobMap(
		mock.NewMockBlockList(ctrl),
		local.NewImmutableBlockListGrowthPolicy(
			/* currentBlocksCount = */ 2,
			/* newBlocksCount = */ 2,
		),
		mock.NewMockErrorLogger(ctrl),
		"no_initial_old_blocks_insertion_time",
		/* blockSizeBytes = */ 16,
		/* oldBlocksCount = */ 2,
		/* newBlocksCount = */ 2,
		[]local.InitialBlockInfo{{CreationTime: time.Unix(1001, 0)}},
	)
	require.GreaterOrEqual(t, getLastRemovedOldBlockInsertionTime(t, "no_initial_old_blocks_insertion_time"), before)
}
