package cas

import (
	"context"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// bufferedChunk is a chunk that has been provided to Write(), but not
// yet stored.
type bufferedChunk struct {
	digest digest.Digest
	chunk  *chunk.Chunk
}

type batchingChunkWriter struct {
	chunkStorage         blobstore.BlobAccess[*chunk.Chunk]
	bufferSemaphore      *semaphore.Weighted
	requestSemaphore     *semaphore.Weighted
	findMissingBatchSize int
}

// NewBatchingChunkWriter creates a ChunkWriter that stores chunks in
// the background, while the caller continues to provide the next ones.
// Chunks are gathered in batches, so that their existence can be
// checked using a single call to FindMissing(). Only the chunks that
// are missing are subsequently stored using Put(). Chunks that occur
// multiple times within the same session are only stored once.
//
// All sessions created by this ChunkWriter share the limits on the
// number of chunks that have been provided, but not yet stored, and on
// the number of concurrent calls against the Chunk Storage.
func NewBatchingChunkWriter(chunkStorage blobstore.BlobAccess[*chunk.Chunk], maximumBufferedChunks, maximumConcurrentRequests int64, findMissingBatchSize int) ChunkWriter {
	return &batchingChunkWriter{
		chunkStorage:         chunkStorage,
		bufferSemaphore:      semaphore.NewWeighted(maximumBufferedChunks),
		requestSemaphore:     semaphore.NewWeighted(maximumConcurrentRequests),
		findMissingBatchSize: findMissingBatchSize,
	}
}

func (cw *batchingChunkWriter) StartWriteSession(ctx context.Context) ChunkWriteSession {
	group, groupCtx := errgroup.WithContext(ctx)
	return &batchingChunkWriteSession{
		writer:   cw,
		group:    group,
		groupCtx: groupCtx,
		written:  map[digest.Digest]struct{}{},
	}
}

// findMissing determines which chunks in a batch are not present in
// the Chunk Storage.
func (cw *batchingChunkWriter) findMissing(ctx context.Context, batch []bufferedChunk) (map[digest.Digest]struct{}, error) {
	if err := util.AcquireSemaphore(ctx, cw.requestSemaphore, 1); err != nil {
		return nil, err
	}
	digests := digest.NewSetBuilder(len(batch))
	for _, bc := range batch {
		digests.Add(bc.digest)
	}
	missing, err := cw.chunkStorage.FindMissing(ctx, digests.Build())
	cw.requestSemaphore.Release(1)
	if err != nil {
		return nil, err
	}

	missingDigests := make(map[digest.Digest]struct{}, missing.Length())
	for _, d := range missing.Items() {
		missingDigests[d] = struct{}{}
	}
	return missingDigests, nil
}

// storeBatch stores the chunks in a batch that are not present in the
// Chunk Storage. Every chunk in the batch is released from the buffer
// once it is known to be stored, or once storing it has failed.
func (cw *batchingChunkWriter) storeBatch(ctx context.Context, batch []bufferedChunk) error {
	missing, err := cw.findMissing(ctx, batch)
	if err != nil {
		cw.bufferSemaphore.Release(int64(len(batch)))
		return err
	}

	missingChunks := make([]bufferedChunk, 0, len(missing))
	for _, bc := range batch {
		if _, ok := missing[bc.digest]; ok {
			missingChunks = append(missingChunks, bc)
		}
	}
	cw.bufferSemaphore.Release(int64(len(batch) - len(missingChunks)))

	group, groupCtx := errgroup.WithContext(ctx)
	var acquireErr error
	for i, bc := range missingChunks {
		if acquireErr = util.AcquireSemaphore(groupCtx, cw.requestSemaphore, 1); acquireErr != nil {
			cw.bufferSemaphore.Release(int64(len(missingChunks) - i))
			break
		}
		group.Go(func() error {
			defer cw.bufferSemaphore.Release(1)
			err := cw.chunkStorage.Put(groupCtx, bc.digest, bc.chunk)
			cw.requestSemaphore.Release(1)
			if err != nil {
				return util.StatusWrap(err, "Failed to save chunk")
			}
			return nil
		})
	}

	// A failed Put() cancels groupCtx, which causes acquireErr. Thus,
	// the error of Put() has priority.
	if err := group.Wait(); err != nil {
		return err
	}
	return acquireErr
}

type batchingChunkWriteSession struct {
	writer   *batchingChunkWriter
	group    *errgroup.Group
	groupCtx context.Context
	written  map[digest.Digest]struct{}
	batch    []bufferedChunk
}

// dispatchBatch starts storing the chunks that have been gathered so
// far in the background.
func (s *batchingChunkWriteSession) dispatchBatch() {
	if len(s.batch) == 0 {
		return
	}
	batch := s.batch
	s.batch = nil
	s.group.Go(func() error {
		return s.writer.storeBatch(s.groupCtx, batch)
	})
}

func (s *batchingChunkWriteSession) Write(d digest.Digest, c *chunk.Chunk) error {
	// Fail early if storing a previous batch has failed. The cause
	// of the failure is returned by Flush().
	if s.groupCtx.Err() != nil {
		return util.StatusFromContext(s.groupCtx)
	}
	if _, ok := s.written[d]; ok {
		return nil
	}

	cw := s.writer
	if !cw.bufferSemaphore.TryAcquire(1) {
		// The buffer is full. Start storing the batch that has
		// been gathered so far before blocking. Otherwise all
		// sessions may end up waiting for buffer space that is
		// held by each other's partially filled batches.
		s.dispatchBatch()
		if err := util.AcquireSemaphore(s.groupCtx, cw.bufferSemaphore, 1); err != nil {
			return err
		}
	}

	s.written[d] = struct{}{}
	s.batch = append(s.batch, bufferedChunk{
		digest: d,
		chunk:  c,
	})
	if len(s.batch) >= cw.findMissingBatchSize {
		s.dispatchBatch()
	}
	return nil
}

func (s *batchingChunkWriteSession) Flush() error {
	s.dispatchBatch()
	return s.group.Wait()
}
