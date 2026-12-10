package coder

import (
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/digest"
)

type maybeChunkCoder struct{}

// NewMaybeChunkCoder creates a Coder that converts between
// chunk.MaybeChunk and *chunk.Chunk.
func NewMaybeChunkCoder() Coder[chunk.MaybeChunk, *chunk.Chunk] {
	return maybeChunkCoder{}
}

func (maybeChunkCoder) Encode(value chunk.MaybeChunk, d digest.Digest) (*chunk.Chunk, error) {
	return value.GetChunk()
}

func (maybeChunkCoder) Decode(value *chunk.Chunk, d digest.Digest) (chunk.MaybeChunk, error) {
	return chunk.NewMaybeChunkFromChunk(value), nil
}
