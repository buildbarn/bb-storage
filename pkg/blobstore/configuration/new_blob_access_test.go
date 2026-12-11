package configuration_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	lossymap_pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/lossymap"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLocalBlobAccessMaximumConcurrentPuts(t *testing.T) {
	t.Run("NegativeLimitBeforeOpeningStorage", func(t *testing.T) {
		_, err := configuration.NewBlobAccessFromConfiguration(nil, &pb.BlobAccessConfiguration{
			Backend: &pb.BlobAccessConfiguration_Local{Local: &pb.LocalBlobAccessConfiguration{MaximumConcurrentPuts: -1}},
		}, configuration.NewCSBlobAccessCreator(nil, 4096))
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Maximum concurrent Put operations must not be negative"), err)
	})
	for _, limit := range []int64{0, 2} {
		for _, hierarchical := range []bool{false, true} {
			info, err := configuration.NewBlobAccessFromConfiguration(nil, &pb.BlobAccessConfiguration{
				Backend: &pb.BlobAccessConfiguration_Local{Local: &pb.LocalBlobAccessConfiguration{
					MaximumConcurrentPuts:     limit,
					HierarchicalInstanceNames: hierarchical,
					OldBlocks:                 1,
					CurrentBlocks:             1,
					NewBlocks:                 1,
					BlocksBackend: &pb.LocalBlobAccessConfiguration_BlocksInMemory_{
						BlocksInMemory: &pb.LocalBlobAccessConfiguration_BlocksInMemory{BlockSizeBytes: 4096},
					},
					KeyLocationMap: &lossymap_pb.HashMapConfiguration{
						Backend: &lossymap_pb.HashMapConfiguration_InMemory_{
							InMemory: &lossymap_pb.HashMapConfiguration_InMemory{Entries: 17},
						},
						MaximumGetAttempts: 16,
						MaximumPutAttempts: 64,
					},
				}},
			}, configuration.NewCSBlobAccessCreator(nil, 4096))
			require.NoError(t, err)
			require.NotNil(t, info.BlobAccess)
		}
	}
}
