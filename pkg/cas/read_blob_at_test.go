package cas_test

import (
	"context"
	"io"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type rangeStore struct {
	blob    digest.Digest
	mapping chunk.Mapping
	chunks  map[digest.Digest][]byte
}

func (s *rangeStore) FetchChunkMapping(ctx context.Context, d digest.Digest) (chunk.Mapping, error) {
	if d != s.blob || s.mapping.Length() == 0 {
		return chunk.Mapping{}, status.Error(codes.NotFound, "No mapping")
	}
	return s.mapping, nil
}

func (s *rangeStore) Read(ctx context.Context, d digest.Digest) ([]byte, error) {
	if data, ok := s.chunks[d]; ok {
		return data, nil
	}
	return nil, status.Error(codes.NotFound, "Missing chunk")
}

// TestReadBlobAtRanges enumerates every partition of a small blob and
// every read around its boundaries. Removing each chunk in turn also
// checks that reads do not depend on chunks outside the requested range.
func TestReadBlobAtRanges(t *testing.T) {
	const blob = "abcdef"
	f := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	for cuts := range 1 << (len(blob) - 1) {
		store := &rangeStore{
			blob:   chunk.NewChunk([]byte(blob)).ComputeDigest(f),
			chunks: map[digest.Digest][]byte{},
		}
		var digests []digest.Digest
		var owners []digest.Digest
		start := 0
		for end := 1; end <= len(blob); end++ {
			if end == len(blob) || cuts&(1<<(end-1)) != 0 {
				c := chunk.NewChunk([]byte(blob[start:end]))
				d := c.ComputeDigest(f)
				store.chunks[d] = c.GetBytes()
				digests = append(digests, d)
				for range end - start {
					owners = append(owners, d)
				}
				start = end
			}
		}

		params := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 1, HorizonSizeBytes: 2}
		if len(digests) == 1 {
			params.MinChunkSizeBytes = 4
			params.HorizonSizeBytes = 8
		} else {
			m, err := chunk.NewMappingFromDigests(digests, uint64(len(blob)), false)
			require.NoError(t, err)
			store.mapping = m
		}

		for _, missing := range append(digests, digest.BadDigest) {
			data := store.chunks[missing]
			delete(store.chunks, missing)
			for off := -1; off <= len(blob)+1; off++ {
				for size := 0; size <= len(blob)+1; size++ {
					buf := make([]byte, size)
					n, err := cas.ReadBlobAt(t.Context(), store, store, params, store.blob, buf, int64(off))
					if off < 0 || off > len(blob) {
						require.Zero(t, n)
						require.Equal(t, codes.InvalidArgument, status.Code(err))
						continue
					}

					// Walk the original blob one byte at a time.
					end := off
					for end < off+size && end < len(blob) && owners[end] != missing {
						end++
					}
					require.Equal(t, blob[off:end], string(buf[:n]), "cuts %b, missing %v, off %d, size %d", cuts, missing, off, size)
					switch {
					case end == off+size:
						require.NoError(t, err)
					case end == len(blob):
						require.ErrorIs(t, err, io.EOF)
					default:
						require.Equal(t, codes.NotFound, status.Code(err))
					}
				}
			}
			if data != nil {
				store.chunks[missing] = data
			}
		}
	}
}
