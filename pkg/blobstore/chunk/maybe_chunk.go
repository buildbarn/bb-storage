package chunk

import (
	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/digest"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MaybeChunk is either a decoded *Chunk, or an encoded chunk with the
// digest it is addressed by. Encoded chunks are decoded and verified on
// demand by GetChunk().
type MaybeChunk struct {
	chunk       *Chunk
	digest      digest.Digest
	encodedData []byte
	compressor  remoteexecution.Compressor_Value
}

// NewMaybeChunkFromChunk wraps a chunk that has already been decoded.
func NewMaybeChunkFromChunk(chunk *Chunk) MaybeChunk {
	return MaybeChunk{chunk: chunk}
}

// NewMaybeChunkFromEncoded creates a MaybeChunk from a chunk in the
// given encoded format, addressed by the provided digest. The data is
// not decoded or verified until GetChunk() is called. Ownership of the
// provided slice is transferred to the MaybeChunk; callers must not
// modify or reuse it afterwards.
func NewMaybeChunkFromEncoded(d digest.Digest, encodedData []byte, compressor remoteexecution.Compressor_Value) MaybeChunk {
	return MaybeChunk{
		digest:      d,
		encodedData: encodedData,
		compressor:  compressor,
	}
}

// GetChunk returns the underlying chunk, decoding and verifying an
// encoded chunk against the digest it is addressed by.
func (mc MaybeChunk) GetChunk() (*Chunk, error) {
	if mc.chunk != nil {
		return mc.chunk, nil
	}
	c, err := NewChunkFromEncoded(mc.encodedData, int(mc.digest.GetSizeBytes()), mc.compressor)
	if err != nil {
		return nil, err
	}
	if actual := c.ComputeDigest(mc.digest.GetDigestFunction()); actual != mc.digest {
		return nil, status.Errorf(codes.InvalidArgument, "Digest mismatch, expected %s, got %s", mc.digest, actual)
	}
	return c, nil
}

// GetEncodedBytes returns the underlying bytes in the given encoded
// format, transcoding them if necessary. No validation is done on the
// returned bytes.
func (mc MaybeChunk) GetEncodedBytes(compressor remoteexecution.Compressor_Value) ([]byte, error) {
	if mc.chunk != nil {
		return mc.chunk.GetEncodedBytes(compressor)
	}
	if mc.compressor == compressor {
		return mc.encodedData, nil
	}
	c, err := NewChunkFromEncoded(mc.encodedData, int(mc.digest.GetSizeBytes()), mc.compressor)
	if err != nil {
		return nil, err
	}
	return c.GetEncodedBytes(compressor)
}
