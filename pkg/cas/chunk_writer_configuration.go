package cas

import (
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewChunkWriterFromConfiguration creates a ChunkWriter that stores
// chunks in the provided Chunk Storage. If no configuration is
// provided, chunks are stored one at a time.
func NewChunkWriterFromConfiguration(chunkStorage blobstore.BlobAccess[*chunk.Chunk], configuration *pb.ChunkWriterConfiguration) (ChunkWriter, error) {
	if configuration == nil {
		return NewSerialChunkWriter(chunkStorage), nil
	}
	if configuration.MaximumBufferedChunks <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "Maximum buffered chunks must be positive, got %d", configuration.MaximumBufferedChunks)
	}
	if configuration.MaximumConcurrentRequests <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "Maximum concurrent requests must be positive, got %d", configuration.MaximumConcurrentRequests)
	}
	if configuration.FindMissingBatchSize <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "Find missing batch size must be positive, got %d", configuration.FindMissingBatchSize)
	}
	return NewBatchingChunkWriter(
		chunkStorage,
		configuration.MaximumBufferedChunks,
		configuration.MaximumConcurrentRequests,
		int(configuration.FindMissingBatchSize),
	), nil
}
