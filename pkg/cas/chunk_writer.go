package cas

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/digest"
)

// ChunkWriter stores chunks in the Chunk Storage (CS). It allows
// ReaderPutter to remain agnostic of the strategy used to store chunks,
// e.g., whether chunks are stored one at a time, or in batches in the
// background.
type ChunkWriter interface {
	// StartWriteSession starts a session for storing the chunks of
	// a single blob. Any work performed by the session is bound to
	// the provided context.
	StartWriteSession(ctx context.Context) ChunkWriteSession
}

// ChunkWriteSession stores the chunks of a single blob. Flush() must
// be called exactly once when done, even if the caller has failed and
// does not intend to complete the write, so that any resources held by
// the session are released.
type ChunkWriteSession interface {
	// Write a chunk with a given digest. The session takes ownership
	// of the chunk. Implementations may store the chunk
	// asynchronously, meaning that a failure to store the chunk may
	// only be reported by a successive call to Write() or Flush().
	Write(d digest.Digest, c *chunk.Chunk) error
	// Flush waits for all chunks provided to Write() to be stored.
	// It returns the first error encountered while storing them.
	Flush() error
}
