package coder_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/coder"
	"github.com/stretchr/testify/require"
)

func TestMaybeChunkCoderEncode(t *testing.T) {
	c := coder.NewMaybeChunkCoder()

	ch := chunk.NewChunk([]byte("Hello"))
	encoded, err := c.Encode(chunk.NewMaybeChunkFromChunk(ch), helloDigest)
	require.NoError(t, err)
	require.Same(t, ch, encoded)
}

func TestMaybeChunkCoderDecode(t *testing.T) {
	c := coder.NewMaybeChunkCoder()

	ch := chunk.NewChunk([]byte("Hello"))
	decoded, err := c.Decode(ch, helloDigest)
	require.NoError(t, err)
	decodedData, err := decoded.GetChunk()
	require.NoError(t, err)
	require.Same(t, ch, decodedData)
}
