package cas

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"
)

type serialChunkWriter struct {
	chunkStorage blobstore.BlobAccess[*chunk.Chunk]
}

// NewSerialChunkWriter creates a ChunkWriter that synchronously stores
// chunks one at a time. For every chunk it first calls FindMissing(),
// followed by Put() if the chunk is not present.
//
// This keeps the overhead per write minimal, at the cost of requiring
// two round trips per chunk.
func NewSerialChunkWriter(chunkStorage blobstore.BlobAccess[*chunk.Chunk]) ChunkWriter {
	return &serialChunkWriter{
		chunkStorage: chunkStorage,
	}
}

func (cw *serialChunkWriter) StartWriteSession(ctx context.Context) ChunkWriteSession {
	return &serialChunkWriteSession{
		ctx:          ctx,
		chunkStorage: cw.chunkStorage,
	}
}

type serialChunkWriteSession struct {
	ctx          context.Context
	chunkStorage blobstore.BlobAccess[*chunk.Chunk]
}

func (s *serialChunkWriteSession) Write(d digest.Digest, c *chunk.Chunk) error {
	missing, err := s.chunkStorage.FindMissing(s.ctx, d.ToSingletonSet())
	if err != nil {
		return err
	}
	if !missing.Empty() {
		if err := s.chunkStorage.Put(s.ctx, d, c); err != nil {
			return util.StatusWrap(err, "Failed to save chunk")
		}
	}
	return nil
}

func (serialChunkWriteSession) Flush() error {
	return nil
}
