package cas_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type replicationStore[T any] struct {
	blobstore.BlobAccess[T]
	entries   map[digest.Digest]T
	beforePut func() error
	afterPut  func() error
}

func (s *replicationStore[T]) Put(ctx context.Context, d digest.Digest, v T) error {
	if s.beforePut != nil {
		if err := s.beforePut(); err != nil {
			return err
		}
	}
	s.entries[d] = v
	if s.afterPut != nil {
		return s.afterPut()
	}
	return nil
}

func (s *replicationStore[T]) Get(ctx context.Context, d digest.Digest) (T, error) {
	v, ok := s.entries[d]
	if !ok {
		return v, status.Errorf(codes.NotFound, "Missing %s", d)
	}
	return v, nil
}

func (s *replicationStore[T]) FindMissing(ctx context.Context, ds digest.Set) (digest.Set, error) {
	missing := digest.NewSetBuilder(ds.Length())
	for _, d := range ds.Items() {
		if _, ok := s.entries[d]; !ok {
			missing.Add(d)
		}
	}
	return missing.Build(), nil
}

type replicationCAS struct {
	params   *remoteexecution.RepMaxCdcParams
	chunks   *replicationStore[*chunk.Chunk]
	mappings *replicationStore[chunk.Mapping]
}

func newReplicationCAS(params *remoteexecution.RepMaxCdcParams) *replicationCAS {
	return &replicationCAS{
		params:   params,
		chunks:   &replicationStore[*chunk.Chunk]{entries: map[digest.Digest]*chunk.Chunk{}},
		mappings: &replicationStore[chunk.Mapping]{entries: map[digest.Digest]chunk.Mapping{}},
	}
}

func (s *replicationCAS) FetchCDCParameters(context.Context, digest.InstanceName) (*remoteexecution.RepMaxCdcParams, error) {
	return s.params, nil
}

// A replicated blob must be readable at the destination and have the
// same chunk mapping as if it had been uploaded there directly.
func TestReplicateCDCParameters(t *testing.T) {
	configs := []*remoteexecution.RepMaxCdcParams{
		{MinChunkSizeBytes: 64},
		{MinChunkSizeBytes: 64, HorizonSizeBytes: 128},
		{MinChunkSizeBytes: 128},
	}
	f := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	rng := rand.New(rand.NewPCG(1, 2))
	data := make([]byte, 1024)
	for i := range data {
		data[i] = byte(rng.Uint32())
	}
	for _, size := range []int{127, 128, 129, 255, 256, 257, 1024} {
		d := chunk.NewChunk(data[:size]).ComputeDigest(f)
		for i, src := range configs {
			for j, dst := range configs {
				t.Run(fmt.Sprintf("%d/%d-to-%d", size, i, j), func(t *testing.T) {
					ctx := t.Context()
					source, sink, direct := newReplicationCAS(src), newReplicationCAS(dst), newReplicationCAS(dst)
					for _, s := range []*replicationCAS{source, direct} {
						require.NoError(t, cas.NewReaderPutter(s.chunks, s.mappings).PutReader(ctx, d, bytes.NewReader(data[:size]), s.params))
					}
					replicator := cas.NewReplicator(
						cas.NewReaderPutter(sink.chunks, sink.mappings),
						cas.NewChunkBytesReader(source.chunks), source.mappings, blobstore.NewBlobAccessMappingFetcher(source.mappings), source,
						sink.chunks, sink.mappings, sink, f.GetInstanceName(),
					)
					require.NoError(t, replicator.Replicate(ctx, d.ToSingletonSet()))
					got, err := cas.GetBytes(ctx, cas.NewChunkBytesReader(sink.chunks), blobstore.NewBlobAccessMappingFetcher(sink.mappings), dst, d, int64(size))
					require.NoError(t, err)
					require.Equal(t, data[:size], got)
					require.True(t, direct.mappings.entries[d].Equals(sink.mappings.entries[d]), "mapping differs from direct upload")
				})
			}
		}
	}
}

func TestReplicateResumesAfterDestinationWriteFailure(t *testing.T) {
	f := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	sourceParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 64}

	// The requested blobs share a prefix, while the unrelated blob is
	// already on the sink and only fetched to check that it survives.
	prefix := bytes.Repeat([]byte{1, 2}, 128)
	blobs := [][]byte{
		append(bytes.Clone(prefix), bytes.Repeat([]byte{3}, 256)...),
		append(bytes.Clone(prefix), bytes.Repeat([]byte{4}, 256)...),
		bytes.Repeat([]byte{5}, 512),
		bytes.Repeat([]byte{6}, 512),
	}
	for _, sinkMin := range []uint64{64, 128} {
		t.Run(fmt.Sprintf("sink-min-%d", sinkMin), func(t *testing.T) {
			ctx := t.Context()
			sinkParams := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: sinkMin}
			source, direct := newReplicationCAS(sourceParams), newReplicationCAS(sinkParams)
			digests := make([]digest.Digest, len(blobs))
			upload := func(t *testing.T, s *replicationCAS, i int) {
				t.Helper()
				require.NoError(t, cas.NewReaderPutter(s.chunks, s.mappings).PutReader(
					ctx, digests[i], bytes.NewReader(blobs[i]), s.params))
			}
			for i, data := range blobs {
				digests[i] = chunk.NewChunk(data).ComputeDigest(f)
				upload(t, source, i)
				upload(t, direct, i)
			}
			request := digest.NewSetBuilder(3).Add(digests[0]).Add(digests[1]).Add(digests[2]).Build()

			run := func(t *testing.T, failAt int, afterWrite bool) int {
				t.Helper()
				sink := newReplicationCAS(sinkParams)
				upload(t, sink, 2)
				upload(t, sink, 3)
				replicator := cas.NewReplicator(
					cas.NewReaderPutter(sink.chunks, sink.mappings),
					cas.NewChunkBytesReader(source.chunks), source.mappings, blobstore.NewBlobAccessMappingFetcher(source.mappings), source,
					sink.chunks, sink.mappings, sink, f.GetInstanceName(),
				)
				verify := func(i int) {
					t.Helper()
					d := digests[i]
					got, err := cas.GetBytes(ctx, cas.NewChunkBytesReader(sink.chunks), blobstore.NewBlobAccessMappingFetcher(sink.mappings), sinkParams, d, d.GetSizeBytes())
					require.NoError(t, err)
					require.Equal(t, blobs[i], got)
					require.True(t, direct.mappings.entries[d].Equals(sink.mappings.entries[d]), "mapping differs from direct upload")
				}
				verify(3)
				writes := 0
				onWrite := func() error {
					writes++
					if writes == failAt {
						return status.Error(codes.Unavailable, "injected write failure")
					}
					return nil
				}
				if afterWrite {
					sink.chunks.afterPut, sink.mappings.afterPut = onWrite, onWrite
				} else {
					sink.chunks.beforePut, sink.mappings.beforePut = onWrite, onWrite
				}
				if failAt > 0 {
					require.Equal(t, codes.Unavailable, status.Code(replicator.Replicate(ctx, request)))
					verify(2)
					verify(3)
				}
				require.NoError(t, replicator.Replicate(ctx, request))
				for i := range blobs {
					verify(i)
				}
				afterCopy := writes
				require.NoError(t, replicator.Replicate(ctx, request))
				require.Equal(t, afterCopy, writes, "retry of completed copy wrote to sink")
				return afterCopy
			}
			cleanWrites := run(t, 0, false)
			require.Greater(t, cleanWrites, 2)
			for n := 1; n <= cleanWrites; n++ {
				t.Run(fmt.Sprintf("before-write-%d", n), func(t *testing.T) { run(t, n, false) })
				t.Run(fmt.Sprintf("after-write-%d", n), func(t *testing.T) { run(t, n, true) })
			}
		})
	}
}
