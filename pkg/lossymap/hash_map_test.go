package lossymap_test

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/lossymap"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

func TestHashMap(t *testing.T) {
	ctrl := gomock.NewController(t)

	recordArray := mock.NewMockRecordArray(ctrl)
	keyHasher := mock.NewMockKeyHasher(ctrl)
	valueComparator := mock.NewMockValueComparator(ctrl)
	m := lossymap.NewHashMap(
		recordArray,
		keyHasher.Call,
		/* recordCount = */ 13,
		valueComparator.Call,
		/* maximumGetAttempts = */ 2,
		/* maximumPutAttempts = */ 2,
		"name",
	)

	valueComparator.EXPECT().Call(gomock.Any(), gomock.Any()).
		DoAndReturn(func(a, b *int) int { return *a - *b }).
		AnyTimes()

	// Key 1 has hash 21, for which attempts 0 and 1 use indices 9
	// and 12. Key 2 has hash 3, for which attempt 1 uses index 3.
	key1, key2 := 1, 2

	// TODO: Make unit testing coverage more complete.

	t.Run("Get", func(t *testing.T) {
		t.Run("TooManyAttempts", func(t *testing.T) {
			// Searching should stop after a finite number of
			// iterations to prevent deadlocks in case the hash
			// table is full. Put() will also only consider a finite
			// number of places to store the record.
			keyHasher.EXPECT().Call(&key1).Return(uint64(21))
			recordArray.EXPECT().Get(uint64(9), 0).Return(lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 2},
				Value:     2000,
			}, nil)
			recordArray.EXPECT().Get(uint64(12), 0).Return(lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 3},
				Value:     3000,
			}, nil)

			_, err := m.Get(1, 0)
			testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "Record not found"), err)
		})
	})

	t.Run("Put", func(t *testing.T) {
		t.Run("SimpleInsertion", func(t *testing.T) {
			// An unused slot should be overwritten immediately.
			keyHasher.EXPECT().Call(&key1).Return(uint64(21))
			recordArray.EXPECT().Get(uint64(9), 0).
				Return(lossymap.Record[int, int]{}, lossymap.ErrRecordInvalidOrExpired)
			recordArray.EXPECT().Put(uint64(9), lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 1},
				Value:     2000,
			}, 0)

			require.NoError(t, m.Put(1, 2000, 0))
		})

		t.Run("OverwriteWithNewer", func(t *testing.T) {
			// Overwriting the same key with a different location is
			// only permitted if the location is newer. This may
			// happen in situations where two clients attempt to
			// upload the same object concurrently.
			keyHasher.EXPECT().Call(&key1).Return(uint64(21))
			recordArray.EXPECT().Get(uint64(9), 0).Return(lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 1},
				Value:     1000,
			}, nil)
			recordArray.EXPECT().Put(uint64(9), lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 1},
				Value:     2000,
			}, 0)

			require.NoError(t, m.Put(1, 2000, 0))
		})

		t.Run("OverwriteWithOlder", func(t *testing.T) {
			// Overwriting the same key with an older location
			// should be ignored.
			keyHasher.EXPECT().Call(&key1).Return(uint64(21))
			recordArray.EXPECT().Get(uint64(9), 0).Return(lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 1},
				Value:     2000,
			}, nil)

			require.NoError(t, m.Put(1, 1000, 0))
		})

		t.Run("TwoAttempts", func(t *testing.T) {
			// In case we collide with an entry with a newer
			// location, the other entry is permitted to stay. We
			// should fall back to an alternative index.
			keyHasher.EXPECT().Call(&key1).Return(uint64(21))
			recordArray.EXPECT().Get(uint64(9), 0).Return(lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 2},
				Value:     2000,
			}, nil)
			recordArray.EXPECT().Get(uint64(12), 0).
				Return(lossymap.Record[int, int]{}, lossymap.ErrRecordInvalidOrExpired)
			locationRecord := lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 1},
				Value:     1000,
			}
			locationRecord.RecordKey.Attempt++
			recordArray.EXPECT().Put(uint64(12), locationRecord, 0)

			require.NoError(t, m.Put(1, 1000, 0))
		})

		t.Run("TwoAttemptsDisplaced", func(t *testing.T) {
			// In case we collide with an entry with an older
			// location, we should displace that entry.
			locationRecord := lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 2},
				Value:     1000,
			}
			keyHasher.EXPECT().Call(&key1).Return(uint64(21))
			recordArray.EXPECT().Get(uint64(9), 0).Return(locationRecord, nil)
			recordArray.EXPECT().Put(uint64(9), lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 1},
				Value:     2000,
			}, 0)
			keyHasher.EXPECT().Call(&key2).Return(uint64(3))
			recordArray.EXPECT().Get(uint64(3), 0).
				Return(lossymap.Record[int, int]{}, lossymap.ErrRecordInvalidOrExpired)
			locationRecord.RecordKey.Attempt++
			recordArray.EXPECT().Put(uint64(3), locationRecord, 0)

			require.NoError(t, m.Put(1, 2000, 0))
		})

		t.Run("Dropped", func(t *testing.T) {
			// If both places at which the record may be
			// stored contain newer records, the record
			// should be dropped. This should be reported to
			// the record array.
			keyHasher.EXPECT().Call(&key1).Return(uint64(21))
			recordArray.EXPECT().Get(uint64(9), 0).Return(lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 2},
				Value:     2000,
			}, nil)
			recordArray.EXPECT().Get(uint64(12), 0).Return(lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 3},
				Value:     3000,
			}, nil)
			recordArray.EXPECT().Drop(lossymap.Record[int, int]{
				RecordKey: lossymap.RecordKey[int]{Key: 1},
				Value:     1000,
			}, 0)

			require.NoError(t, m.Put(1, 1000, 0))
		})
	})
}

func TestHashMapProbeSequences(t *testing.T) {
	// A map that is half full and uses the recommended 16 get
	// attempts should not drop records with uniformly distributed
	// keys. This is not the case if keys whose hashes differ only
	// in their lowest bits probe the same slots, as clusters of
	// occupied slots then form.
	const recordCount = 100000
	valueComparator := func(a, b *int) int { return *a - *b }
	m := lossymap.NewHashMap(
		lossymap.NewLowerBoundComparingRecordArray(
			lossymap.NewSimpleRecordArray[[sha256.Size]byte, int](recordCount),
			valueComparator,
		),
		func(key *[sha256.Size]byte) uint64 { return binary.LittleEndian.Uint64(key[:]) },
		recordCount,
		valueComparator,
		/* maximumGetAttempts = */ 16,
		/* maximumPutAttempts = */ 64,
		"name",
	)

	keys := make([][sha256.Size]byte, recordCount/2)
	for i := range keys {
		keys[i] = sha256.Sum256(binary.LittleEndian.AppendUint64(nil, uint64(i)))
		require.NoError(t, m.Put(keys[i], i+1, 1))
	}
	for i, key := range keys {
		value, err := m.Get(key, 1)
		require.NoError(t, err)
		require.Equal(t, i+1, value)
	}
}
