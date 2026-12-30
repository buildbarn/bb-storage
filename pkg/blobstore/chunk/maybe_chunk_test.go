package chunk_test

import (
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/zstd"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	maybeChunkHelloDigest = digest.MustNewDigest("", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 5)
	maybeChunkWorldDigest = digest.MustNewDigest("", remoteexecution.DigestFunction_MD5, "f5a7924e621e84c9280a9a27e1bcb7f6", 5)
)

func TestMaybeChunkFromChunk(t *testing.T) {
	c := chunk.NewChunk([]byte("Hello"))
	mc := chunk.NewMaybeChunkFromChunk(c)

	// A chunk that has already been decompressed and verified is
	// returned as-is, without any additional work.
	got, err := mc.GetChunk()
	require.NoError(t, err)
	require.Same(t, c, got)
}

func TestMaybeChunkFromEncoded(t *testing.T) {
	t.Run("IdentityGetChunk", func(t *testing.T) {
		mc := chunk.NewMaybeChunkFromEncoded(maybeChunkHelloDigest, []byte("Hello"), remoteexecution.Compressor_IDENTITY)

		c, err := mc.GetChunk()
		require.NoError(t, err)
		require.Equal(t, []byte("Hello"), c.GetBytes())
	})

	t.Run("ZSTDGetChunk", func(t *testing.T) {
		compressed := zstd.Encode([]byte("Hello"))
		mc := chunk.NewMaybeChunkFromEncoded(maybeChunkHelloDigest, compressed, remoteexecution.Compressor_ZSTD)

		c, err := mc.GetChunk()
		require.NoError(t, err)
		require.Equal(t, []byte("Hello"), c.GetBytes())
	})

	t.Run("DigestMismatch", func(t *testing.T) {
		mc := chunk.NewMaybeChunkFromEncoded(maybeChunkHelloDigest, []byte("World"), remoteexecution.Compressor_IDENTITY)

		_, err := mc.GetChunk()
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("IdentityBufferTooLarge", func(t *testing.T) {
		mc := chunk.NewMaybeChunkFromEncoded(
			digest.MustNewDigest("", remoteexecution.DigestFunction_MD5, "8b1a9953c4611296a827abf8c47804d7", 4),
			[]byte("Hello"),
			remoteexecution.Compressor_IDENTITY,
		)

		_, err := mc.GetChunk()
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})
}

func TestMaybeChunkGetEncodedBytes(t *testing.T) {
	t.Run("Validated", func(t *testing.T) {
		mc := chunk.NewMaybeChunkFromChunk(chunk.NewChunk([]byte("Hello")))

		encoded, err := mc.GetEncodedBytes(remoteexecution.Compressor_IDENTITY)
		require.NoError(t, err)
		require.Equal(t, []byte("Hello"), encoded)
	})

	t.Run("PassThrough", func(t *testing.T) {
		compressed := zstd.Encode([]byte("Hello"))
		mc := chunk.NewMaybeChunkFromEncoded(maybeChunkHelloDigest, compressed, remoteexecution.Compressor_ZSTD)

		// Requesting the format that the chunk is already stored in
		// must return the stored bytes unchanged.
		encoded, err := mc.GetEncodedBytes(remoteexecution.Compressor_ZSTD)
		require.NoError(t, err)
		require.Equal(t, compressed, encoded)
	})

	t.Run("Transcode", func(t *testing.T) {
		mc := chunk.NewMaybeChunkFromEncoded(maybeChunkHelloDigest, []byte("Hello"), remoteexecution.Compressor_IDENTITY)

		encoded, err := mc.GetEncodedBytes(remoteexecution.Compressor_ZSTD)
		require.NoError(t, err)
		decoded, err := zstd.Decode(encoded, 5)
		require.NoError(t, err)
		require.Equal(t, []byte("Hello"), decoded)
	})

	t.Run("TranscodeDoesNotValidate", func(t *testing.T) {
		// Transcoding only changes the representation of the data. It
		// does not verify the data against its digest, even if the
		// stored digest names different bytes.
		mc := chunk.NewMaybeChunkFromEncoded(maybeChunkWorldDigest, []byte("World"), remoteexecution.Compressor_IDENTITY)

		encoded, err := mc.GetEncodedBytes(remoteexecution.Compressor_ZSTD)
		require.NoError(t, err)
		decoded, err := zstd.Decode(encoded, 5)
		require.NoError(t, err)
		require.Equal(t, []byte("World"), decoded)
	})
}
