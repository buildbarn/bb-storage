package local_test

import (
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/clock"
	pb "github.com/buildbarn/bb-storage/pkg/proto/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.uber.org/mock/gomock"
)

func TestPersistentBlockListPersistentState(t *testing.T) {
	ctrl := gomock.NewController(t)

	blockAllocator := mock.NewMockBlockAllocator(ctrl)
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(1000, 0))
	blockList, initialBlocks := local.NewPersistentBlockList(blockAllocator, clock, 1, nil)
	require.Empty(t, initialBlocks)

	// The persistent state should match up with how the BlockList
	// was constructed.
	oldestEpochID, blockStateList := blockList.GetPersistentState()
	require.Equal(t, uint32(1), oldestEpochID)
	require.Empty(t, blockStateList)

	// Attach a couple of new blocks. These should not be part of
	// the persistent state yet, as no epochs were persisted after
	// their creation.
	block1 := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlock().Return(block1, &pb.BlockLocation{
		OffsetBytes: 0,
		SizeBytes:   160,
	}, nil)
	clock.EXPECT().Now().Return(time.Unix(1001, 0))
	require.NoError(t, blockList.PushBack())
	block2 := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlock().Return(block2, &pb.BlockLocation{
		OffsetBytes: 160,
		SizeBytes:   160,
	}, nil)
	clock.EXPECT().Now().Return(time.Unix(1002, 0))
	require.NoError(t, blockList.PushBack())
	block3 := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlock().Return(block3, &pb.BlockLocation{
		OffsetBytes: 320,
		SizeBytes:   160,
	}, nil)
	clock.EXPECT().Now().Return(time.Unix(1003, 0))
	require.NoError(t, blockList.PushBack())

	oldestEpochID, blockStateList = blockList.GetPersistentState()
	require.Equal(t, uint32(1), oldestEpochID)
	require.Empty(t, blockStateList)

	// Attempt to write a couple of blobs into one of the blocks.
	// This should cause the BlockPutwakeup to trigger. Still, this
	// data hasn't been persisted, so GetPersistentState() should
	// still not return any blocks.
	for i := 0; i < 5; i++ {
		block2.EXPECT().HasSpace(int64(5)).Return(true)
		require.True(t, blockList.HasSpace(1, 5))

		block2.EXPECT().Put(int64(5)).Return(func(data []byte) local.BlockPutFinalizer {
			require.Equal(t, []byte("Hello"), data)
			return func() (int64, error) { return int64(i) * 16, nil }
		})
		offset, err := blockList.Put(1, 5)([]byte("Hello"))()
		require.NoError(t, err)
		require.Equal(t, int64(i)*16, offset)
	}

	blockReference, epoch1HashSeed := blockList.BlockIndexToBlockReference(1)
	require.Equal(t, local.BlockReference{
		EpochID:        1,
		BlocksFromLast: 1,
	}, blockReference)

	<-blockList.GetBlockPutWakeup()

	oldestEpochID, blockStateList = blockList.GetPersistentState()
	require.Equal(t, uint32(1), oldestEpochID)
	require.Empty(t, blockStateList)

	// Successfully synchronize data to disk. This should cause the
	// next call to GetPersistentState() to return all of the
	// blocks.
	blockList.NotifySyncStarting(false)
	blockList.NotifySyncCompleted()

	oldestEpochID, blockStateList = blockList.GetPersistentState()
	require.Equal(t, uint32(1), oldestEpochID)
	require.Equal(t, []*pb.BlockState{
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 0,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 0,
			EpochHashSeeds:   []uint64{},
			CreationTime:     timestamppb.New(time.Unix(1001, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 160,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 69,
			EpochHashSeeds:   []uint64{},
			CreationTime:     timestamppb.New(time.Unix(1002, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 320,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 0,
			EpochHashSeeds:   []uint64{epoch1HashSeed},
			CreationTime:     timestamppb.New(time.Unix(1003, 0)),
		},
	}, blockStateList)

	// Write some more blobs into storage. These didn't make it into
	// epoch 1 (which got synced), which is why their
	// BlockReferences should refer to epoch 2. This new epoch
	// shouldn't be returned by GetPersistentState() yet.
	for i := 0; i < 3; i++ {
		block1.EXPECT().HasSpace(int64(5)).Return(true)
		require.True(t, blockList.HasSpace(0, 5))

		block1.EXPECT().Put(int64(5)).Return(func(data []byte) local.BlockPutFinalizer {
			require.Equal(t, []byte("Hello"), data)
			return func() (int64, error) { return int64(i) * 16, nil }
		})
		offset, err := blockList.Put(0, 5)([]byte("Hello"))()
		require.NoError(t, err)
		require.Equal(t, int64(i)*16, offset)
	}

	blockReference, epoch2HashSeed := blockList.BlockIndexToBlockReference(0)
	require.Equal(t, local.BlockReference{
		EpochID:        2,
		BlocksFromLast: 2,
	}, blockReference)

	oldestEpochID, blockStateList = blockList.GetPersistentState()
	require.Equal(t, uint32(1), oldestEpochID)
	require.Equal(t, []*pb.BlockState{
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 0,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 0,
			EpochHashSeeds:   []uint64{},
			CreationTime:     timestamppb.New(time.Unix(1001, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 160,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 69,
			EpochHashSeeds:   []uint64{},
			CreationTime:     timestamppb.New(time.Unix(1002, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 320,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 0,
			EpochHashSeeds:   []uint64{epoch1HashSeed},
			CreationTime:     timestamppb.New(time.Unix(1003, 0)),
		},
	}, blockStateList)

	// Sync even more data. This should cause epoch 2 to be reported
	// as part of GetPersistentState() as well. The write offset for
	// the first block should also be increased now.
	blockList.NotifySyncStarting(false)
	blockList.NotifySyncCompleted()

	oldestEpochID, blockStateList = blockList.GetPersistentState()
	require.Equal(t, uint32(1), oldestEpochID)
	require.Equal(t, []*pb.BlockState{
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 0,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 37,
			EpochHashSeeds:   []uint64{},
			CreationTime:     timestamppb.New(time.Unix(1001, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 160,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 69,
			EpochHashSeeds:   []uint64{},
			CreationTime:     timestamppb.New(time.Unix(1002, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 320,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 0,
			EpochHashSeeds:   []uint64{epoch1HashSeed, epoch2HashSeed},
			CreationTime:     timestamppb.New(time.Unix(1003, 0)),
		},
	}, blockStateList)

	// Start releasing a block. This should cause the
	// BlockReleaseWakeup to trigger, which is should be used to
	// write out the latest persistent state immediately.
	blockList.PopFront()

	<-blockList.GetBlockReleaseWakeup()

	// Calling NotifyPersistentStateWritten() on its own isn't
	// sufficient to release the underlying block. This is because
	// we have at no point called GetPersistentState() to obtain a
	// copy of the state without the first block in it.
	blockList.NotifyPersistentStateWritten()

	// By calling GetPersistentState() followed by
	// NotifyPersistentStateWritten(), the first block will be
	// released entirely.
	oldestEpochID, blockStateList = blockList.GetPersistentState()
	require.Equal(t, uint32(1), oldestEpochID)
	require.Equal(t, []*pb.BlockState{
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 160,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 69,
			EpochHashSeeds:   []uint64{},
			CreationTime:     timestamppb.New(time.Unix(1002, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 320,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 0,
			EpochHashSeeds:   []uint64{epoch1HashSeed, epoch2HashSeed},
			CreationTime:     timestamppb.New(time.Unix(1003, 0)),
		},
	}, blockStateList)

	block1.EXPECT().Release()
	blockList.NotifyPersistentStateWritten()
}

func TestPersistentBlockListPutInterruptedByPopFront(t *testing.T) {
	ctrl := gomock.NewController(t)

	blockAllocator := mock.NewMockBlockAllocator(ctrl)
	blockList, initialBlocks := local.NewPersistentBlockList(blockAllocator, clock.SystemClock, 0, nil)
	require.Empty(t, initialBlocks)

	// Attach a Block to the BlockList in which we're going to write
	// some data.
	block := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlock().Return(block, &pb.BlockLocation{
		OffsetBytes: 0,
		SizeBytes:   160,
	}, nil)
	require.NoError(t, blockList.PushBack())

	blockPutWriter := mock.NewMockBlockPutWriter(ctrl)
	block.EXPECT().Put(int64(5)).Return(blockPutWriter.Call)

	putWriter := blockList.Put(0, 5)

	// Release the Block.
	block.EXPECT().Release()
	blockList.PopFront()

	oldestEpochID, blockStateList := blockList.GetPersistentState()
	require.Equal(t, uint32(0), oldestEpochID)
	require.Empty(t, blockStateList)
	blockList.NotifyPersistentStateWritten()

	// Because writing is permitted without holding any locks, there
	// is nothing we can do to prevent the write from occurring. It
	// should still be directed against the underlying Block.
	blockPutWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(data []byte) local.BlockPutFinalizer {
		require.Equal(t, []byte("Hello"), data)
		return func() (int64, error) { return 0, nil }
	})
	putFinalizer := putWriter([]byte("Hello"))

	// Finalizing the write should fail, as the Block against which
	// it occurred is no longer addressable.
	_, err := putFinalizer()
	testutil.RequireEqualStatus(t, status.Error(codes.Internal, "The block to which this blob was written, has already been released"), err)

	// Because the write failed to finalize, the caller isn't going
	// to call BlockIndexToBlockReference(). The current epoch ID
	// should therefore still be zero, even if we forced a
	// synchronization of all data.
	verifyEpochIDStaysAtZero(t, blockList)
}

func TestPersistentBlockListRestorePersistentState(t *testing.T) {
	ctrl := gomock.NewController(t)

	// For every block passed in from previous persistent state, a
	// call to the BlockAllocator should be performed to request a
	// block at that specific offset.
	blockAllocator := mock.NewMockBlockAllocator(ctrl)
	block1 := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlockAtLocation(&pb.BlockLocation{
		OffsetBytes: 0,
		SizeBytes:   160,
	}, int64(42)).Return(block1, true)
	block2 := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlockAtLocation(&pb.BlockLocation{
		OffsetBytes: 160,
		SizeBytes:   160,
	}, int64(103)).Return(block2, true)

	// The second block lacks a creation time, as if it was written
	// by an older version. It should be assumed to be created when
	// the BlockList is constructed.
	clock := mock.NewMockClock(ctrl)
	clock.EXPECT().Now().Return(time.Unix(2000, 0))
	blockList, initialBlocks := local.NewPersistentBlockList(blockAllocator, clock, 5, []*pb.BlockState{
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 0,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 42,
			EpochHashSeeds:   []uint64{0x7c9dbac171efb2ee},
			CreationTime:     timestamppb.New(time.Unix(1000, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 160,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 103,
			EpochHashSeeds:   []uint64{0x598d432e782bf169, 0xff2c0b9d38a2b09c},
		},
	})
	require.Equal(t, []local.InitialBlockInfo{
		{CreationTime: time.Unix(1000, 0).UTC()},
		{CreationTime: time.Unix(2000, 0)},
	}, initialBlocks)

	// GetPersistentState() should return exactly what was passed in
	// when the BlockList was constructed, with the missing creation
	// time filled in.
	oldestEpochID, blockStateList := blockList.GetPersistentState()
	require.Equal(t, uint32(5), oldestEpochID)
	require.Equal(t, []*pb.BlockState{
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 0,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 42,
			EpochHashSeeds:   []uint64{0x7c9dbac171efb2ee},
			CreationTime:     timestamppb.New(time.Unix(1000, 0)),
		},
		{
			BlockLocation: &pb.BlockLocation{
				OffsetBytes: 160,
				SizeBytes:   160,
			},
			WriteOffsetBytes: 103,
			EpochHashSeeds:   []uint64{0x598d432e782bf169, 0xff2c0b9d38a2b09c},
			CreationTime:     timestamppb.New(time.Unix(2000, 0)),
		},
	}, blockStateList)

	// We store the write offset in bytes in the Protobuf messages.
	// When allocating data, we should use round these offsets to
	// the next sector.
	block1.EXPECT().HasSpace(int64(112)).Return(true)
	require.True(t, blockList.HasSpace(0, 112))
	block1.EXPECT().HasSpace(int64(113)).Return(false)
	require.False(t, blockList.HasSpace(0, 113))

	block2.EXPECT().HasSpace(int64(48)).Return(true)
	require.True(t, blockList.HasSpace(1, 48))
	block2.EXPECT().HasSpace(int64(49)).Return(false)
	require.False(t, blockList.HasSpace(1, 49))
}

func TestPersistentBlockListPushBackAfterFinalSync(t *testing.T) {
	blockList, _ := local.NewPersistentBlockList(nil, clock.SystemClock, 0, nil)

	blockList.NotifySyncStarting(true)

	require.Equal(
		t,
		status.Error(codes.Unavailable, "Cannot write object to storage, as storage is shutting down"),
		blockList.PushBack(),
	)
}

func TestPersistentBlockListPutAfterFinalSync1(t *testing.T) {
	// Writing to a block list consists of calling Put(), which returns a
	// putWriter to be called, which in turn returns a putFinalizer to be
	// called. Make sure error is returned if closed for writing early.
	ctrl := gomock.NewController(t)

	blockAllocator := mock.NewMockBlockAllocator(ctrl)
	blockList, initialBlocks := local.NewPersistentBlockList(blockAllocator, clock.SystemClock, 0, nil)
	require.Empty(t, initialBlocks)

	// Attach a Block to the BlockList in which we're going to write
	// some data.
	block := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlock().Return(block, &pb.BlockLocation{
		OffsetBytes: 0,
		SizeBytes:   160,
	}, nil)
	require.NoError(t, blockList.PushBack())

	// Close for writing even before calling Put.
	blockList.NotifySyncStarting(true)

	putWriter := blockList.Put(0, 5)

	oldestEpochID, blockStateList := blockList.GetPersistentState()
	require.Equal(t, uint32(0), oldestEpochID)
	require.Empty(t, blockStateList)
	blockList.NotifyPersistentStateWritten()

	// Not expecting block.EXPECT().Put().
	putFinalizer := putWriter([]byte("Hello"))

	_, err := putFinalizer()
	require.Equal(
		t,
		status.Error(codes.Unavailable, "Cannot write object to storage, as storage is shutting down"),
		err,
	)

	// When closed for writing, the epoch ID should not change.
	verifyEpochIDStaysAtZero(t, blockList)
}

func TestPersistentBlockListPutAfterFinalSync2(t *testing.T) {
	// Writing to a block list consists of calling Put(), which returns a
	// putWriter to be called, which in turn returns a putFinalizer to be
	// called. Make sure error is returned if closed for writing in the last
	// minute.
	ctrl := gomock.NewController(t)

	blockAllocator := mock.NewMockBlockAllocator(ctrl)
	blockList, initialBlocks := local.NewPersistentBlockList(blockAllocator, clock.SystemClock, 0, nil)
	require.Empty(t, initialBlocks)

	// Attach a Block to the BlockList in which we're going to write
	// some data.
	block := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlock().Return(block, &pb.BlockLocation{
		OffsetBytes: 0,
		SizeBytes:   160,
	}, nil)
	require.NoError(t, blockList.PushBack())

	blockPutWriter := mock.NewMockBlockPutWriter(ctrl)
	block.EXPECT().Put(int64(5)).Return(blockPutWriter.Call)

	putWriter := blockList.Put(0, 5)

	oldestEpochID, blockStateList := blockList.GetPersistentState()
	require.Equal(t, uint32(0), oldestEpochID)
	require.Empty(t, blockStateList)
	blockList.NotifyPersistentStateWritten()

	// Close for writing after receiving the putWriter.
	blockList.NotifySyncStarting(true)

	// Because writing is permitted without holding any locks, there
	// is nothing we can do to prevent the write from occurring. It
	// should still be directed against the underlying Block.
	blockPutWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(data []byte) local.BlockPutFinalizer {
		require.Equal(t, []byte("Hello"), data)
		return func() (int64, error) { return 0, nil }
	})

	putFinalizer := putWriter([]byte("Hello"))

	_, err := putFinalizer()
	require.Equal(
		t,
		status.Error(codes.Unavailable, "Cannot write object to storage, as storage is shutting down"),
		err,
	)

	// When closed for writing, the epoch ID should not change.
	verifyEpochIDStaysAtZero(t, blockList)
}

func TestPersistentBlockListPutAfterFinalSync3(t *testing.T) {
	// Writing to a block list consists of calling Put(), which returns a
	// putWriter to be called, which in turn returns a putFinalizer to be
	// called. Make sure error is returned if closed for writing in the last
	// minute.
	ctrl := gomock.NewController(t)

	blockAllocator := mock.NewMockBlockAllocator(ctrl)
	blockList, initialBlocks := local.NewPersistentBlockList(blockAllocator, clock.SystemClock, 0, nil)
	require.Empty(t, initialBlocks)

	// Attach a Block to the BlockList in which we're going to write
	// some data.
	block := mock.NewMockBlock(ctrl)
	blockAllocator.EXPECT().NewBlock().Return(block, &pb.BlockLocation{
		OffsetBytes: 0,
		SizeBytes:   160,
	}, nil)
	require.NoError(t, blockList.PushBack())

	blockPutWriter := mock.NewMockBlockPutWriter(ctrl)
	block.EXPECT().Put(int64(5)).Return(blockPutWriter.Call)

	putWriter := blockList.Put(0, 5)

	oldestEpochID, blockStateList := blockList.GetPersistentState()
	require.Equal(t, uint32(0), oldestEpochID)
	require.Empty(t, blockStateList)
	blockList.NotifyPersistentStateWritten()

	// Because writing is permitted without holding any locks, there
	// is nothing we can do to prevent the write from occurring. It
	// should still be directed against the underlying Block.
	blockPutWriter.EXPECT().Call(gomock.Any()).DoAndReturn(func(data []byte) local.BlockPutFinalizer {
		require.Equal(t, []byte("Hello"), data)
		return func() (int64, error) { return 0, nil }
	})
	putFinalizer := putWriter([]byte("Hello"))

	// Close for writing in the last minute.
	blockList.NotifySyncStarting(true)

	_, err := putFinalizer()
	require.Equal(
		t,
		status.Error(codes.Unavailable, "Cannot write object to storage, as storage is shutting down"),
		err,
	)

	// When closed for writing, the epoch ID should not change.
	verifyEpochIDStaysAtZero(t, blockList)
}

func verifyEpochIDStaysAtZero(t *testing.T, blockList *local.PersistentBlockList) {
	// When BlockIndexToBlockReference() has not been called, the current
	// epoch ID should therefore still be zero, even if we forced a
	// synchronization of all data.
	oldestEpochID, blockStateList := blockList.GetPersistentState()
	require.Equal(t, uint32(0), oldestEpochID)
	require.Empty(t, blockStateList)

	blockList.NotifySyncStarting(false)
	blockList.NotifySyncCompleted()

	oldestEpochID, blockStateList = blockList.GetPersistentState()
	require.Equal(t, uint32(0), oldestEpochID)
	require.Empty(t, blockStateList)
}
