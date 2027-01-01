package chunkmappingvalidating_test

import (
	"bytes"
	"context"
	"io"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunkmappingvalidating"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.uber.org/mock/gomock"
)

// mustComputeDigest is a test helper to easily generate digests from
// byte slices.
func mustComputeDigest(t *testing.T, digestFunction digest.Function, data []byte) digest.Digest {
	t.Helper()
	generator := digestFunction.NewGenerator(int64(len(data)))
	_, err := generator.Write(data)
	require.NoError(t, err)
	return generator.Sum()
}

var testCDCParams = &remoteexecution.RepMaxCdcParams{
	MinChunkSizeBytes: 1024,
	HorizonSizeBytes:  8 * 1024,
}

func TestChunkMappingValidatingBlobAccessGetServesStoredMapping(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, mock.NewMockReaderPutter(ctrl))

	blobDigest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "deadbeefdeadbeefdeadbeefdeadbeef", 2048)
	chunk1Digest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "abbaabbaabbaabbaabbaabbaabbaabba", 1024)
	chunk2Digest := digest.MustNewDigest("hello", remoteexecution.DigestFunction_MD5, "cafebabecafebabecafebabecafebabe", 1024)

	storedChunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk1Digest, chunk2Digest}, uint64(blobDigest.GetSizeBytes()), false)
	require.NoError(t, err)
	chunkMappingStorage.EXPECT().Get(gomock.Any(), blobDigest).Return(storedChunkMapping, nil)

	chunkMapping, err := validatingCMS.Get(ctx, blobDigest)
	require.NoError(t, err)
	require.Equal(t, []digest.Digest{chunk1Digest, chunk2Digest}, chunkMapping.GetDigests(blobDigest.GetInstanceName()))
}

func TestChunkMappingValidatingBlobAccessGetMissingBlob(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, mock.NewMockReaderPutter(ctrl))

	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	blobDigest := mustComputeDigest(t, digestFunction, []byte("Hello, World!"))

	chunkMappingStorage.EXPECT().Get(gomock.Any(), blobDigest).Return(chunk.Mapping{}, status.Error(codes.NotFound, "Blob not found"))

	_, err := validatingCMS.Get(ctx, blobDigest)
	require.Error(t, err)
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestChunkMappingValidatingBlobAccessPutManualSplice(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	readerPutter := mock.NewMockReaderPutter(ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, readerPutter)

	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)

	chunk1Data := []byte("Hello, ")
	chunk1Digest := mustComputeDigest(t, digestFunction, chunk1Data)
	chunk2Data := []byte("World!")
	chunk2Digest := mustComputeDigest(t, digestFunction, chunk2Data)

	expectedFullData := []byte("Hello, World!")
	fullBlobDigest := mustComputeDigest(t, digestFunction, expectedFullData)

	cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digestFunction.GetInstanceName()).Return(testCDCParams, nil)
	chunkMappingStorage.EXPECT().FindMissing(gomock.Any(), digest.EmptySet).Return(digest.EmptySet, nil)
	chunkStorage.EXPECT().FindMissing(gomock.Any(), digest.NewSetBuilder(2).Add(chunk1Digest).Add(chunk2Digest).Build()).Return(digest.EmptySet, nil)
	chunkMappingStorage.EXPECT().Get(gomock.Any(), fullBlobDigest).Return(chunk.Mapping{}, status.Error(codes.NotFound, "Blob not found"))
	chunkBytesReader.EXPECT().Read(gomock.Any(), chunk1Digest).Return(chunk1Data, nil)
	chunkBytesReader.EXPECT().Read(gomock.Any(), chunk2Digest).Return(chunk2Data, nil)
	readerPutter.EXPECT().PutReader(gomock.Any(), fullBlobDigest, gomock.Any(), testCDCParams).DoAndReturn(
		func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, expectedFullData, data)
			return nil
		},
	)

	chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk1Digest, chunk2Digest}, uint64(fullBlobDigest.GetSizeBytes()), false)
	require.NoError(t, err)
	err = validatingCMS.Put(ctx, fullBlobDigest, chunkMapping)
	require.NoError(t, err)
}

func TestChunkMappingValidatingBlobAccessPutCanonicalization(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	readerPutter := mock.NewMockReaderPutter(ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, readerPutter)

	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)

	blobData := bytes.Repeat([]byte("testdatafortests"), 250)
	chunk1Data := blobData[:len(blobData)/2]
	chunk1Digest := mustComputeDigest(t, digestFunction, chunk1Data)
	chunk2Data := blobData[len(blobData)/2:]
	chunk2Digest := mustComputeDigest(t, digestFunction, chunk2Data)

	fullBlobDigest := mustComputeDigest(t, digestFunction, blobData)

	// The stored chunk mapping is recomputed by the ReaderPutter;
	// see pkg/cas/reader_putter_test.go. The validating layer only
	// needs to accept the non-canonical chunks and delegate.
	cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digestFunction.GetInstanceName()).Return(testCDCParams, nil)
	chunkMappingStorage.EXPECT().FindMissing(gomock.Any(), digest.EmptySet).Return(digest.EmptySet, nil)
	chunkStorage.EXPECT().FindMissing(gomock.Any(), digest.NewSetBuilder(2).Add(chunk1Digest).Add(chunk2Digest).Build()).Return(digest.EmptySet, nil)
	chunkMappingStorage.EXPECT().Get(gomock.Any(), fullBlobDigest).Return(chunk.Mapping{}, status.Error(codes.NotFound, "Blob not found"))
	chunkBytesReader.EXPECT().Read(gomock.Any(), chunk1Digest).Return(chunk1Data, nil)
	chunkBytesReader.EXPECT().Read(gomock.Any(), chunk2Digest).Return(chunk2Data, nil)
	readerPutter.EXPECT().PutReader(gomock.Any(), fullBlobDigest, gomock.Any(), testCDCParams).DoAndReturn(
		func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, blobData, data)
			return nil
		},
	)

	chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk1Digest, chunk2Digest}, uint64(fullBlobDigest.GetSizeBytes()), false)
	require.NoError(t, err)
	err = validatingCMS.Put(ctx, fullBlobDigest, chunkMapping)
	require.NoError(t, err)
}

func TestChunkMappingValidatingBlobAccessPutMissingChunk(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, mock.NewMockReaderPutter(ctrl))

	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	chunk1Bytes := []byte("A ")
	chunk1Digest := mustComputeDigest(t, digestFunction, chunk1Bytes)
	chunk2Digest := mustComputeDigest(t, digestFunction, []byte("ghost"))
	blobDigest := mustComputeDigest(t, digestFunction, []byte("A ghost"))

	cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digestFunction.GetInstanceName()).Return(testCDCParams, nil)
	chunkMappingStorage.EXPECT().FindMissing(gomock.Any(), digest.EmptySet).Return(digest.EmptySet, nil)
	chunkStorage.EXPECT().FindMissing(gomock.Any(), digest.NewSetBuilder(2).Add(chunk1Digest).Add(chunk2Digest).Build()).Return(chunk2Digest.ToSingletonSet(), nil)

	chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk1Digest, chunk2Digest}, uint64(blobDigest.GetSizeBytes()), false)
	require.NoError(t, err)
	err = validatingCMS.Put(ctx, blobDigest, chunkMapping)
	require.Error(t, err)
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestChunkMappingValidatingBlobAccessPutMatchingStoredMapping(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	readerPutter := mock.NewMockReaderPutter(ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, readerPutter)

	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	blobData := bytes.Repeat([]byte("testdatafortests"), 250)
	chunk1Data := blobData[:len(blobData)/2]
	chunk1Digest := mustComputeDigest(t, digestFunction, chunk1Data)
	chunk2Data := blobData[len(blobData)/2:]
	chunk2Digest := mustComputeDigest(t, digestFunction, chunk2Data)
	blobDigest := mustComputeDigest(t, digestFunction, blobData)

	chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk1Digest, chunk2Digest}, uint64(blobDigest.GetSizeBytes()), false)
	require.NoError(t, err)

	// The mapping that is already in storage is identical to the one
	// being put, so the expensive reassembly is skipped. Note that the
	// stored mapping is validated while the supplied one is not, which
	// must not affect the comparison.
	storedChunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk1Digest, chunk2Digest}, uint64(blobDigest.GetSizeBytes()), true)
	require.NoError(t, err)

	cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digestFunction.GetInstanceName()).Return(testCDCParams, nil)
	chunkMappingStorage.EXPECT().FindMissing(gomock.Any(), digest.EmptySet).Return(digest.EmptySet, nil)
	chunkStorage.EXPECT().FindMissing(gomock.Any(), digest.NewSetBuilder(2).Add(chunk1Digest).Add(chunk2Digest).Build()).Return(digest.EmptySet, nil)
	chunkMappingStorage.EXPECT().Get(gomock.Any(), blobDigest).Return(storedChunkMapping, nil)

	err = validatingCMS.Put(ctx, blobDigest, chunkMapping)
	require.NoError(t, err)
}

func TestChunkMappingValidatingBlobAccessPutStoredMappingDiffers(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	readerPutter := mock.NewMockReaderPutter(ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, readerPutter)

	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	blobData := append(bytes.Repeat([]byte("a"), 2000), bytes.Repeat([]byte("b"), 2000)...)
	chunk1Data := blobData[:2000]
	chunk1Digest := mustComputeDigest(t, digestFunction, chunk1Data)
	chunk2Data := blobData[2000:]
	chunk2Digest := mustComputeDigest(t, digestFunction, chunk2Data)
	blobDigest := mustComputeDigest(t, digestFunction, blobData)

	chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk1Digest, chunk2Digest}, uint64(blobDigest.GetSizeBytes()), false)
	require.NoError(t, err)

	// The stored mapping contains the same chunks in a different
	// order, so it does not match and the blob is reassembled.
	storedChunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk2Digest, chunk1Digest}, uint64(blobDigest.GetSizeBytes()), true)
	require.NoError(t, err)

	cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digestFunction.GetInstanceName()).Return(testCDCParams, nil)
	chunkMappingStorage.EXPECT().FindMissing(gomock.Any(), digest.EmptySet).Return(digest.EmptySet, nil)
	chunkStorage.EXPECT().FindMissing(gomock.Any(), digest.NewSetBuilder(2).Add(chunk1Digest).Add(chunk2Digest).Build()).Return(digest.EmptySet, nil)
	chunkMappingStorage.EXPECT().Get(gomock.Any(), blobDigest).Return(storedChunkMapping, nil)
	chunkBytesReader.EXPECT().Read(gomock.Any(), chunk1Digest).Return(chunk1Data, nil)
	chunkBytesReader.EXPECT().Read(gomock.Any(), chunk2Digest).Return(chunk2Data, nil)
	readerPutter.EXPECT().PutReader(gomock.Any(), blobDigest, gomock.Any(), testCDCParams).DoAndReturn(
		func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, blobData, data)
			return nil
		},
	)

	err = validatingCMS.Put(ctx, blobDigest, chunkMapping)
	require.NoError(t, err)
}

func TestChunkMappingValidatingBlobAccessPutRepeatedChunks(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	readerPutter := mock.NewMockReaderPutter(ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, readerPutter)

	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)

	chunkAData := []byte("A")
	digestA := mustComputeDigest(t, digestFunction, chunkAData)
	chunkBData := []byte("B")
	digestB := mustComputeDigest(t, digestFunction, chunkBData)

	// Repeated chunks may only be checked for existence once.
	expectedData := []byte("AABA")
	expectedDigest := mustComputeDigest(t, digestFunction, expectedData)

	cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digestFunction.GetInstanceName()).Return(testCDCParams, nil)
	chunkMappingStorage.EXPECT().FindMissing(gomock.Any(), digest.EmptySet).Return(digest.EmptySet, nil)
	chunkStorage.EXPECT().FindMissing(gomock.Any(), digest.NewSetBuilder(2).Add(digestA).Add(digestB).Build()).Return(digest.EmptySet, nil)
	chunkMappingStorage.EXPECT().Get(gomock.Any(), expectedDigest).Return(chunk.Mapping{}, status.Error(codes.NotFound, "Blob not found"))
	chunkBytesReader.EXPECT().Read(gomock.Any(), digestA).Return(chunkAData, nil).Times(3)
	chunkBytesReader.EXPECT().Read(gomock.Any(), digestB).Return(chunkBData, nil)
	readerPutter.EXPECT().PutReader(gomock.Any(), expectedDigest, gomock.Any(), testCDCParams).DoAndReturn(
		func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, expectedData, data)
			return nil
		},
	)

	chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{digestA, digestA, digestB, digestA}, uint64(expectedDigest.GetSizeBytes()), false)
	require.NoError(t, err)
	err = validatingCMS.Put(ctx, expectedDigest, chunkMapping)
	require.NoError(t, err)
}

func TestChunkMappingValidatingBlobAccessPutValidatedPassthrough(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	chunkBytesReader := mock.NewMockReader[[]byte](ctrl)
	validatingCMS := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(chunkMappingStorage, chunkStorage, cdcParametersFetcher, chunkBytesReader, mock.NewMockReaderPutter(ctrl))

	digestFunction := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	chunk1Digest := mustComputeDigest(t, digestFunction, []byte("Hello, "))
	chunk2Digest := mustComputeDigest(t, digestFunction, []byte("World!"))
	blobDigest := mustComputeDigest(t, digestFunction, []byte("Hello, World!"))

	// Validated chunk mappings are pushed directly to the downstream
	// blob store without any verification.
	validatedChunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunk1Digest, chunk2Digest}, uint64(blobDigest.GetSizeBytes()), true)
	require.NoError(t, err)
	chunkMappingStorage.EXPECT().Put(ctx, blobDigest, validatedChunkMapping).Return(nil)

	err = validatingCMS.Put(ctx, blobDigest, validatedChunkMapping)
	require.NoError(t, err)
}

func TestFindMissingRefinesMappingAndChunkPresence(t *testing.T) {
	ctx := context.Background()
	function := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	chunks := make([][2]digest.Digest, 2)
	blobs := make([]digest.Digest, len(chunks))
	mappings := make([]chunk.Mapping, len(chunks))
	for i := range chunks {
		first := bytes.Repeat([]byte{byte(2*i + 1)}, 1024)
		second := bytes.Repeat([]byte{byte(2*i + 2)}, 1024)
		chunks[i] = [2]digest.Digest{
			mustComputeDigest(t, function, first),
			mustComputeDigest(t, function, second),
		}
		blobs[i] = mustComputeDigest(t, function, append(first, second...))
		mapping, err := chunk.NewMappingFromDigests(chunks[i][:], uint64(blobs[i].GetSizeBytes()), true)
		require.NoError(t, err)
		mappings[i] = mapping
	}
	requested := digest.NewSetBuilder(2).Add(blobs[0]).Add(blobs[1]).Build()

	const (
		present = iota
		mappingMissing
		mappingEvicted
		chunkMissing
		stateCount
	)
	for first := range stateCount {
		for second := range stateCount {
			states := []int{first, second}
			ctrl := gomock.NewController(t)
			cms := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
			cs := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
			sut := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(cms, cs, nil, nil, nil)

			missingAtProbe := digest.NewSetBuilder(2)
			expected := digest.NewSetBuilder(2)
			for i, state := range states {
				d := blobs[i]
				if state != present {
					expected.Add(d)
				}
				switch state {
				case mappingMissing:
					missingAtProbe.Add(d)
				case mappingEvicted:
					cms.EXPECT().Get(ctx, d).Return(chunk.Mapping{}, status.Error(codes.NotFound, "evicted"))
				default:
					cms.EXPECT().Get(ctx, d).Return(mappings[i], nil)
					chunkDigests := digest.NewSetBuilder(2).Add(chunks[i][0]).Add(chunks[i][1]).Build()
					missing := digest.EmptySet
					if state == chunkMissing {
						missing = chunks[i][0].ToSingletonSet()
					}
					cs.EXPECT().FindMissing(ctx, chunkDigests).Return(missing, nil)
				}
			}
			cms.EXPECT().FindMissing(ctx, requested).Return(missingAtProbe.Build(), nil)
			got, err := sut.FindMissing(ctx, requested)
			require.NoError(t, err, "states %v", states)
			require.Equal(t, expected.Build(), got, "states %v", states)
			ctrl.Finish()
		}
	}
}

func TestPutReportsStorageErrorsWhileCheckingChunks(t *testing.T) {
	ctx := context.Background()
	function := digest.MustNewFunction("instance", remoteexecution.DigestFunction_SHA256)
	firstData := bytes.Repeat([]byte{1}, 1024)
	secondData := bytes.Repeat([]byte{2}, 1024)
	first := mustComputeDigest(t, function, firstData)
	second := mustComputeDigest(t, function, secondData)
	blob := mustComputeDigest(t, function, append(firstData, secondData...))
	mapping, err := chunk.NewMappingFromDigests([]digest.Digest{first, second}, uint64(blob.GetSizeBytes()), false)
	require.NoError(t, err)
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Internal} {
		t.Run(code.String(), func(t *testing.T) {
			for _, checkMappings := range []bool{true, false} {
				ctrl := gomock.NewController(t)
				cms := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
				cs := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
				params := mock.NewMockCDCParametersFetcher(ctrl)
				params.EXPECT().FetchCDCParameters(ctx, blob.GetInstanceName()).Return(testCDCParams, nil)
				sut := chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(cms, cs, params, nil, nil)
				failure := status.Error(code, "storage error")
				if checkMappings {
					cms.EXPECT().FindMissing(ctx, digest.EmptySet).Return(digest.EmptySet, failure)
				} else {
					cms.EXPECT().FindMissing(ctx, digest.EmptySet).Return(digest.EmptySet, nil)
					cs.EXPECT().FindMissing(ctx, digest.NewSetBuilder(2).Add(first).Add(second).Build()).Return(digest.EmptySet, failure)
				}
				require.Equal(t, code, status.Code(sut.Put(ctx, blob, mapping)))
				ctrl.Finish()
			}
		})
	}
}
