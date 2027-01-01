package cdcproptest_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/auth"
	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcservers"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/digest"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protojson"
)

// Use separate local stores so we can rotate out chunks without
// displacing the mappings that refer to them.
func newLocalCAS(t *testing.T) remoteexecution.ContentAddressableStorageServer {
	t.Helper()
	const config = `{
		"chunkStorage": {"local": {
			"keyLocationMap": {"inMemory": {"entries": 4096}, "maximumGetAttempts": 32, "maximumPutAttempts": 64},
			"oldBlocks": 1, "currentBlocks": 2, "newBlocks": 1,
			"blocksInMemory": {"blockSizeBytes": 1024},
			"chunkingParameters": {"minChunkSizeBytes": 64, "horizonSizeBytes": 512}
		}},
		"chunkMappingStorage": {"chunkMappingValidating": {"backend": {"local": {
			"keyLocationMap": {"inMemory": {"entries": 4096}, "maximumGetAttempts": 32, "maximumPutAttempts": 64},
			"oldBlocks": 1, "currentBlocks": 2, "newBlocks": 1,
			"blocksInMemory": {"blockSizeBytes": 4096}
		}}}}
	}`
	var cfg pb.ContentAddressableStorageConfiguration
	require.NoError(t, protojson.Unmarshal([]byte(config), &cfg))
	info, err := configuration.NewCASFromConfiguration(nil, &cfg, nil, 1<<20)
	require.NoError(t, err)
	allow := auth.NewStaticAuthorizer(func(digest.InstanceName) bool { return true })
	return grpcservers.NewContentAddressableStorageServer(info.ChunkStorage, info.ChunkMappingStorage,
		info.CDCParametersFetcher, cas.NewReaderPutter(info.ChunkStorage, info.ChunkMappingStorage),
		allow, allow, 1<<20, 1000)
}

func digestOf(data []byte) *remoteexecution.Digest {
	return &remoteexecution.Digest{Hash: fmt.Sprintf("%x", sha256.Sum256(data)), SizeBytes: int64(len(data))}
}

func TestBatchUploadDigestAgreement(t *testing.T) {
	encoder, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true))
	require.NoError(t, err)
	defer encoder.Close()
	for _, compressor := range []remoteexecution.Compressor_Value{remoteexecution.Compressor_IDENTITY, remoteexecution.Compressor_ZSTD} {
		for _, size := range []int{0, 1, 127, 128, 129, 511, 512, 513} {
			t.Run(fmt.Sprintf("%s/%d", compressor, size), func(t *testing.T) {
				server := newLocalCAS(t)
				data := bytes.Repeat([]byte{42}, size)
				d := digestOf(data)
				// Mix valid and invalid entries for one digest. Even
				// after a hit, each entry must be checked independently.
				var batch remoteexecution.BatchUpdateBlobsRequest
				inputs := [][]byte{append(bytes.Clone(data), 1), data, append(bytes.Clone(data), 2)}
				if size > 0 {
					inputs = append(inputs, data[:size-1], bytes.Repeat([]byte{41}, size))
				}
				inputs = append(inputs, data)
				for _, input := range inputs {
					if compressor == remoteexecution.Compressor_ZSTD {
						input = encoder.EncodeAll(input, nil)
					}
					batch.Requests = append(batch.Requests, &remoteexecution.BatchUpdateBlobsRequest_Request{
						Digest: d, Data: input, Compressor: compressor,
					})
				}
				res, err := server.BatchUpdateBlobs(t.Context(), &batch)
				require.NoError(t, err)
				require.Len(t, res.Responses, len(inputs))
				for i, input := range inputs {
					want := codes.InvalidArgument
					if bytes.Equal(input, data) {
						want = codes.OK
					}
					require.Equal(t, want, codes.Code(res.Responses[i].Status.GetCode()), "entry %d", i)
				}
				read, err := server.BatchReadBlobs(t.Context(), &remoteexecution.BatchReadBlobsRequest{Digests: []*remoteexecution.Digest{d}})
				require.NoError(t, err)
				require.Len(t, read.Responses, 1)
				require.Equal(t, codes.OK, codes.Code(read.Responses[0].Status.GetCode()))
				require.True(t, bytes.Equal(data, read.Responses[0].Data))
			})
		}
	}
}

func TestSharedChunkAvailability(t *testing.T) {
	ctx := t.Context()
	server := newLocalCAS(t)
	upload := func(data []byte) {
		t.Helper()
		res, err := server.BatchUpdateBlobs(ctx, &remoteexecution.BatchUpdateBlobsRequest{
			Requests: []*remoteexecution.BatchUpdateBlobsRequest_Request{{Digest: digestOf(data), Data: data}},
		})
		require.NoError(t, err)
		require.Len(t, res.Responses, 1)
		require.Equal(t, codes.OK, codes.Code(res.Responses[0].Status.GetCode()))
	}

	// A blob of exactly twice the minimum size must split into two
	// equal parts. Include repeated chunks and both possible orders.
	chunks := [][]byte{bytes.Repeat([]byte{1}, 64), bytes.Repeat([]byte{2}, 64), bytes.Repeat([]byte{3}, 64)}
	var digests []*remoteexecution.Digest
	var blobs [][]byte
	var needed []int
	for i, left := range chunks {
		for j, right := range chunks {
			data := bytes.Join([][]byte{left, right}, nil)
			upload(data)
			blobs = append(blobs, data)
			digests = append(digests, digestOf(data))
			needed = append(needed, 1<<i|1<<j)
		}
	}

	check := func(present int) {
		t.Helper()
		var missing []string
		read, err := server.BatchReadBlobs(ctx, &remoteexecution.BatchReadBlobsRequest{Digests: digests})
		require.NoError(t, err)
		require.Len(t, read.Responses, len(blobs))
		for i, item := range read.Responses {
			require.Equal(t, digests[i].Hash, item.Digest.Hash)
			if needed[i]&present == needed[i] {
				require.Equal(t, codes.OK, codes.Code(item.Status.GetCode()))
				require.Equal(t, blobs[i], item.Data)
			} else {
				require.Equal(t, codes.NotFound, codes.Code(item.Status.GetCode()))
				require.Empty(t, item.Data)
				missing = append(missing, digests[i].Hash)
			}
		}
		res, err := server.FindMissingBlobs(ctx, &remoteexecution.FindMissingBlobsRequest{BlobDigests: digests})
		require.NoError(t, err)
		var got []string
		for _, d := range res.MissingBlobDigests {
			got = append(got, d.Hash)
		}
		require.ElementsMatch(t, missing, got)
	}

	check((1 << len(chunks)) - 1)
	for mask := range 1 << len(chunks) {
		// Force several full rotations of the 4 KiB chunk store.
		// These single-chunk writes never touch the mapping store.
		for i := range 64 {
			upload(bytes.Repeat([]byte{byte(10 + i)}, 127))
		}
		check(0)
		for i, data := range chunks {
			if mask&(1<<i) != 0 {
				upload(data)
			}
		}
		check(mask)
		// A repeated upload must also restore missing chunks,
		// even though the mapping itself survived eviction.
		for i, data := range blobs {
			upload(data)
			mask |= needed[i]
			check(mask)
		}
	}
}
