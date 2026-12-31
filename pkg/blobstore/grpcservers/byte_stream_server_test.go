package grpcservers_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"testing"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcservers"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	bb_zstd "github.com/buildbarn/bb-storage/pkg/zstd"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"google.golang.org/genproto/googleapis/bytestream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"go.uber.org/mock/gomock"
)

func readAndDecompressZSTD(t *testing.T, ctx context.Context, client bytestream.ByteStreamClient, resourceName string, readOffset int64) []byte {
	t.Helper()
	req, err := client.Read(ctx, &bytestream.ReadRequest{
		ResourceName: resourceName,
		ReadOffset:   readOffset,
	})
	require.NoError(t, err)

	var compressedData []byte
	for {
		response, err := req.Recv()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		compressedData = append(compressedData, response.Data...)
	}

	decoder, err := zstd.NewReader(nil)
	require.NoError(t, err)
	decompressedData, err := decoder.DecodeAll(compressedData, nil)
	decoder.Close()
	require.NoError(t, err)
	return decompressedData
}

func TestByteStreamServer(t *testing.T) {
	ctrl, ctx := gomock.WithContext(context.Background(), t)

	// Create an RPC server/client pair.
	l := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	chunkStorage := mock.NewMockBlobAccess[*chunk.Chunk](ctrl)
	chunkMappingStorage := mock.NewMockBlobAccess[chunk.Mapping](ctrl)
	cdcParametersFetcher := mock.NewMockCDCParametersFetcher(ctrl)
	zstdPool := bb_zstd.NewUnboundedPool(
		[]zstd.EOption{zstd.WithEncoderConcurrency(1)},
		[]zstd.DOption{zstd.WithDecoderConcurrency(1)},
	)
	readerPutter := mock.NewMockReaderPutter(ctrl)
	bytestream.RegisterByteStreamServer(server, grpcservers.NewByteStreamServer(chunkStorage, chunkMappingStorage, cdcParametersFetcher, zstdPool, readerPutter))
	go func() {
		require.NoError(t, server.Serve(l))
	}()
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		return l.Dial()
	}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer server.Stop()
	defer conn.Close()
	client := bytestream.NewByteStreamClient(conn)

	t.Run("ReadBadResourceName", func(t *testing.T) {
		// Attempt to access a bad resource name.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "This is an incorrect resource name",
		})
		require.NoError(t, err)
		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Invalid resource naming scheme"), err)
	})

	t.Run("ReadInvalidDigestLength", func(t *testing.T) {
		// Invalid digest length.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "blobs/cafebabe/12",
		})
		require.NoError(t, err)
		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Unsupported digest function \"cafebabe\""), err)
	})

	t.Run("ReadUppercaseDigest", func(t *testing.T) {
		// Non-lowercase xdigits in hash.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "blobs/89D5739BAABBBE65BE35CBE61C88E06D/12",
		})
		require.NoError(t, err)
		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Non-hexadecimal character in digest hash: U+0044 'D'"), err)
	})

	t.Run("ReadNegativeSizeInDigest", func(t *testing.T) {
		// Negative size in digest.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "blobs/e811818f80d9c3c22d577ba83d6196788e553bb408535bb42105cdff726a60ab/-42",
		})
		require.NoError(t, err)
		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Invalid digest size: -42 bytes"), err)
	})

	singleChunkParameters := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 1 << 20, HorizonSizeBytes: 2 << 20}
	twoChunksParameters := &remoteexecution.RepMaxCdcParams{MinChunkSizeBytes: 10, HorizonSizeBytes: 20}

	t.Run("ReadSuccessEmptyInstance", func(t *testing.T) {
		// Attempt to fetch the small blob without an instance name.
		digest1 := digest.MustNewDigest("", remoteexecution.DigestFunction_MD5, "09f7e02f1290be211da707a266f153b3", 5)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		chunkStorage.EXPECT().Get(gomock.Any(), digest1).Return(chunk.NewChunk([]byte("Hello")), nil)

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "blobs/09f7e02f1290be211da707a266f153b3/5",
		})
		require.NoError(t, err)
		readResponse, err := req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte("Hello"), readResponse.Data)
		_, err = req.Recv()
		require.Equal(t, io.EOF, err)
	})

	t.Run("ReadSuccessNonEmptyInstance", func(t *testing.T) {
		// Attempt to fetch the large blob with an instance name.
		digest1 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "3538d378083b9afa5ffad767f7269509", 22)
		chunkDigest1 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "0538d378083b9afa5ffad767f7269509", 10)
		chunkDigest2 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "1538d378083b9afa5ffad767f7269509", 10)
		chunkDigest3 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "2538d378083b9afa5ffad767f7269509", 2)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("debian8")).Return(twoChunksParameters, nil)
		chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunkDigest1, chunkDigest2, chunkDigest3}, 22, false)
		require.NoError(t, err)
		chunkMappingStorage.EXPECT().Get(
			gomock.Any(),
			digest1,
		).Return(
			chunkMapping,
			nil,
		)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest1,
		).Return(chunk.NewChunk([]byte("This is a ")), nil)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest2,
		).Return(chunk.NewChunk([]byte("long messa")), nil)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest3,
		).Return(chunk.NewChunk([]byte("ge")), nil)

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "debian8/blobs/3538d378083b9afa5ffad767f7269509/22",
		})
		require.NoError(t, err)
		readResponse, err := req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte("This is a "), readResponse.Data)
		readResponse, err = req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte("long messa"), readResponse.Data)
		readResponse, err = req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte("ge"), readResponse.Data)
		_, err = req.Recv()
		require.Equal(t, io.EOF, err)
	})

	t.Run("ReadZSTDCompression", func(t *testing.T) {
		// Test reading with ZSTD compression.
		originalData := []byte("This is a test message that should be compressed with ZSTD")
		digest1 := digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, "8b2c3f8a9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f61", 58)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		chunkStorage.EXPECT().Get(gomock.Any(), digest1).Return(chunk.NewChunk(originalData), nil)

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "compressed-blobs/zstd/8b2c3f8a9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f61/58",
		})
		require.NoError(t, err)

		var compressedData []byte
		for {
			response, err := req.Recv()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			compressedData = append(compressedData, response.Data...)
		}

		decoder, err := zstd.NewReader(nil)
		require.NoError(t, err)
		defer decoder.Close()

		decompressedData, err := decoder.DecodeAll(compressedData, nil)
		require.NoError(t, err)
		require.Equal(t, originalData, decompressedData)
	})
	t.Run("ReadZSTDCompressionLargeData", func(t *testing.T) {
		// Test reading large data with ZSTD compression.
		originalData := make([]byte, 100000)
		for i := range originalData {
			originalData[i] = byte(i % 256)
		}

		digest1 := digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2", 100000)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		chunkStorage.EXPECT().Get(gomock.Any(), digest1).Return(chunk.NewChunk(originalData), nil)

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "compressed-blobs/zstd/a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2/100000",
		})
		require.NoError(t, err)

		var compressedData []byte
		for {
			response, err := req.Recv()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			compressedData = append(compressedData, response.Data...)
		}

		decoder, err := zstd.NewReader(nil)
		require.NoError(t, err)
		defer decoder.Close()

		decompressedData, err := decoder.DecodeAll(compressedData, nil)
		require.NoError(t, err)
		require.Equal(t, originalData, decompressedData)

		// Compressed data should be smaller than original data.
		require.Less(t, len(compressedData), len(originalData))
	})

	t.Run("ReadZSTDCompressionWithOffset", func(t *testing.T) {
		originalData := []byte("This is a test message that should be compressed with ZSTD")
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("")).Return(singleChunkParameters, nil)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			digest.MustNewDigest("", remoteexecution.DigestFunction_SHA256, "8b2c3f8a9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f61", 58),
		).Return(chunk.NewChunk(originalData), nil)

		decompressedData := readAndDecompressZSTD(t, ctx, client, "compressed-blobs/zstd/8b2c3f8a9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f61/58", 17)
		require.Equal(t, originalData[17:], decompressedData)
	})

	t.Run("ReadZSTDCompressionWithReadLimit", func(t *testing.T) {
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "compressed-blobs/zstd/8b2c3f8a9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f61/58",
			ReadLimit:    10,
		})
		require.NoError(t, err)
		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Read limits are not permitted for compressed blobs"), err)
	})

	t.Run("ReadZSTDCompressionResumedMultipleTimes", func(t *testing.T) {
		originalData := []byte("This is a test message that should survive multiple interrupted and resumed downloads")
		digestFunction := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
		generator := digestFunction.NewGenerator(int64(len(originalData)))
		_, err := generator.Write(originalData)
		require.NoError(t, err)
		blobDigest := generator.Sum()
		resourceName := fmt.Sprintf("compressed-blobs/zstd/%s/%d", blobDigest.GetHashString(), len(originalData))
		offsets := []int64{0, 13, 47, int64(len(originalData))}

		var downloadedData []byte
		for i := 0; i < len(offsets)-1; i++ {
			cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("")).Return(singleChunkParameters, nil)
			chunkStorage.EXPECT().Get(
				gomock.Any(),
				blobDigest,
			).Return(chunk.NewChunk(originalData), nil)

			decompressedData := readAndDecompressZSTD(t, ctx, client, resourceName, offsets[i])

			bytesConsumedBeforeInterruption := offsets[i+1] - offsets[i]
			require.GreaterOrEqual(t, int64(len(decompressedData)), bytesConsumedBeforeInterruption)
			downloadedData = append(downloadedData, decompressedData[:bytesConsumedBeforeInterruption]...)
		}
		require.Len(t, downloadedData, len(originalData))
		downloadedDataGenerator := digestFunction.NewGenerator(int64(len(downloadedData)))
		_, err = downloadedDataGenerator.Write(downloadedData)
		require.NoError(t, err)
		require.Equal(t, blobDigest, downloadedDataGenerator.Sum())
		require.Equal(t, originalData, downloadedData)
	})

	t.Run("ReadUnsupportedCompression", func(t *testing.T) {
		// Test reading with unsupported compression type.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "compressed-blobs/gzip/8b2c3f8a9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f61/58",
		})
		require.NoError(t, err)
		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.Unimplemented, "Unsupported compression scheme \"gzip\""), err)
	})

	t.Run("ReadNegativeReadOffset", func(t *testing.T) {
		// Attempt to fetch a blob with a negative offset.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "ubuntu1804/blobs/6fc422233a40a75a1f028e11c3cd1140/7",
			ReadOffset:   -4,
		})
		require.NoError(t, err)

		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Negative read offset: -4"), err)
	})

	t.Run("ReadOffsetBeyondEnd", func(t *testing.T) {
		// Attempt to fetch a blob with a offset beyond the size
		// of the blob.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "ubuntu1804/blobs/ad3c8ac9eef32188da352082244b3598/13",
			ReadOffset:   100,
		})
		require.NoError(t, err)
		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Buffer is 13 bytes in size, while a read at offset 100 was requested"), err)
	})

	t.Run("ReadSuccessWithOffset", func(t *testing.T) {
		// Attempt to fetch a lblob with an instance name and offset.
		digest1 := digest.MustNewDigest("ubuntu1804", remoteexecution.DigestFunction_MD5, "da39a3ee5e6b4b0d3255bfef95601890", 19)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("ubuntu1804")).Return(singleChunkParameters, nil)
		chunkStorage.EXPECT().Get(gomock.Any(), digest1).Return(chunk.NewChunk([]byte("This offset message")), nil)

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "ubuntu1804/blobs/da39a3ee5e6b4b0d3255bfef95601890/19",
			ReadOffset:   4,
		})
		require.NoError(t, err)
		readResponse, err := req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte(" offset message"), readResponse.Data)
		_, err = req.Recv()
		require.Equal(t, io.EOF, err)
	})

	t.Run("ReadSuccessChunkedWithOffset", func(t *testing.T) {
		// Fetch the tail of a multi-chunk blob starting in the
		// middle of the second chunk.
		digest1 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "4538d378083b9afa5ffad767f7269509", 22)
		chunkDigest1 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "4538d378083b9afa5ffad767f7269508", 10)
		chunkDigest2 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "4538d378083b9afa5ffad767f7269507", 10)
		chunkDigest3 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "4538d378083b9afa5ffad767f7269506", 2)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("debian8")).Return(twoChunksParameters, nil)
		chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunkDigest1, chunkDigest2, chunkDigest3}, 22, false)
		require.NoError(t, err)
		chunkMappingStorage.EXPECT().Get(
			gomock.Any(),
			digest1,
		).Return(
			chunkMapping,
			nil,
		)
		// The first chunk lies completely before the read offset
		// and must not be fetched.
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest2,
		).Return(chunk.NewChunk([]byte("long messa")), nil)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest3,
		).Return(chunk.NewChunk([]byte("ge")), nil)

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "debian8/blobs/4538d378083b9afa5ffad767f7269509/22",
			ReadOffset:   14,
		})
		require.NoError(t, err)
		readResponse, err := req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte(" messa"), readResponse.Data)
		readResponse, err = req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte("ge"), readResponse.Data)
		_, err = req.Recv()
		require.Equal(t, io.EOF, err)
	})

	t.Run("ReadSuccessChunkedWithOffsetAtChunkBoundary", func(t *testing.T) {
		// A read offset that coincides with a chunk boundary
		// should start the stream at the beginning of that chunk.
		digest1 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "5538d378083b9afa5ffad767f7269509", 22)
		chunkDigest1 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "5538d378083b9afa5ffad767f7269508", 10)
		chunkDigest2 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "5538d378083b9afa5ffad767f7269507", 10)
		chunkDigest3 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "5538d378083b9afa5ffad767f7269506", 2)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("debian8")).Return(twoChunksParameters, nil)
		chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunkDigest1, chunkDigest2, chunkDigest3}, 22, false)
		require.NoError(t, err)
		chunkMappingStorage.EXPECT().Get(
			gomock.Any(),
			digest1,
		).Return(
			chunkMapping,
			nil,
		)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest2,
		).Return(chunk.NewChunk([]byte("long messa")), nil)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest3,
		).Return(chunk.NewChunk([]byte("ge")), nil)

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "debian8/blobs/5538d378083b9afa5ffad767f7269509/22",
			ReadOffset:   10,
		})
		require.NoError(t, err)
		readResponse, err := req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte("long messa"), readResponse.Data)
		readResponse, err = req.Recv()
		require.NoError(t, err)
		require.Equal(t, []byte("ge"), readResponse.Data)
		_, err = req.Recv()
		require.Equal(t, io.EOF, err)
	})

	t.Run("ReadSuccessChunkedWithOffsetAtEnd", func(t *testing.T) {
		// A read offset equal to the blob size is valid and
		// should yield an empty stream. No storage access is
		// needed to serve it.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "debian8/blobs/6538d378083b9afa5ffad767f7269509/22",
			ReadOffset:   22,
		})
		require.NoError(t, err)
		_, err = req.Recv()
		require.Equal(t, io.EOF, err)
	})

	t.Run("ReadSuccessEmptyBlob", func(t *testing.T) {
		// The empty blob is always present and contains no data.
		// It can be served without contacting storage at all.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "blobs/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855/0",
		})
		require.NoError(t, err)
		_, err = req.Recv()
		require.Equal(t, io.EOF, err)
	})

	t.Run("ReadSuccessEmptyBlobZSTDCompression", func(t *testing.T) {
		// Reading the empty blob with compression applied also
		// yields an empty stream, without contacting storage.
		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "compressed-blobs/zstd/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855/0",
		})
		require.NoError(t, err)
		_, err = req.Recv()
		require.Equal(t, io.EOF, err)
	})

	t.Run("ReadChunkedZSTDCompressionWithOffset", func(t *testing.T) {
		// Test reading with ZSTD compression where the read
		// offset references the uncompressed stream.
		digest1 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "7538d378083b9afa5ffad767f7269509", 22)
		chunkDigest1 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "7538d378083b9afa5ffad767f7269508", 10)
		chunkDigest2 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "7538d378083b9afa5ffad767f7269507", 10)
		chunkDigest3 := digest.MustNewDigest("debian8", remoteexecution.DigestFunction_MD5, "7538d378083b9afa5ffad767f7269506", 2)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("debian8")).Return(twoChunksParameters, nil)
		chunkMapping, err := chunk.NewMappingFromDigests([]digest.Digest{chunkDigest1, chunkDigest2, chunkDigest3}, 22, false)
		require.NoError(t, err)
		chunkMappingStorage.EXPECT().Get(
			gomock.Any(),
			digest1,
		).Return(
			chunkMapping,
			nil,
		)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest2,
		).Return(chunk.NewChunk([]byte("long messa")), nil)
		chunkStorage.EXPECT().Get(
			gomock.Any(),
			chunkDigest3,
		).Return(chunk.NewChunk([]byte("ge")), nil)

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "debian8/compressed-blobs/zstd/7538d378083b9afa5ffad767f7269509/22",
			ReadOffset:   14,
		})
		require.NoError(t, err)

		var compressedData []byte
		for {
			response, err := req.Recv()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			compressedData = append(compressedData, response.Data...)
		}

		decoder, err := zstd.NewReader(nil)
		require.NoError(t, err)
		defer decoder.Close()

		decompressedData, err := decoder.DecodeAll(compressedData, nil)
		require.NoError(t, err)
		require.Equal(t, []byte(" message"), decompressedData)
	})

	t.Run("ReadChunkWithDelayedValidation", func(t *testing.T) {
		// Chunks that have not been validated yet are forwarded
		// to the client without validating them, as the client
		// is responsible for doing that. The digest used here
		// does not match the data, which goes by unnoticed.
		data := bytes.Repeat([]byte("Hello"), 1000)
		compressed := bb_zstd.Encode(data)
		digest1 := digest.MustNewDigest("fedora28", remoteexecution.DigestFunction_MD5, "f2e3f6aeb3cd1ea1b1b8ea6e3d0e7e8f", int64(len(data)))
		expectGet := func(compressed []byte) {
			c, err := chunk.NewChunkWithDelayedValidation(compressed, digest1, remoteexecution.Compressor_ZSTD)
			require.NoError(t, err)
			cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("fedora28")).Return(singleChunkParameters, nil)
			chunkStorage.EXPECT().Get(gomock.Any(), digest1).Return(c, nil)
		}
		recvAll := func(request *bytestream.ReadRequest) ([]byte, error) {
			req, err := client.Read(ctx, request)
			require.NoError(t, err)
			var received []byte
			for {
				response, err := req.Recv()
				if err == io.EOF {
					return received, nil
				}
				if err != nil {
					return nil, err
				}
				received = append(received, response.Data...)
			}
		}

		// Compressed reads from the start relay the frame as is.
		expectGet(compressed)
		received, err := recvAll(&bytestream.ReadRequest{
			ResourceName: "fedora28/compressed-blobs/zstd/f2e3f6aeb3cd1ea1b1b8ea6e3d0e7e8f/5000",
		})
		require.NoError(t, err)
		require.Equal(t, compressed, received)

		// Compressed reads at an offset and uncompressed reads
		// cause the chunk to be decompressed.
		expectGet(compressed)
		require.Equal(t, data[4321:], readAndDecompressZSTD(t, ctx, client, "fedora28/compressed-blobs/zstd/f2e3f6aeb3cd1ea1b1b8ea6e3d0e7e8f/5000", 4321))

		expectGet(compressed)
		received, err = recvAll(&bytestream.ReadRequest{
			ResourceName: "fedora28/blobs/f2e3f6aeb3cd1ea1b1b8ea6e3d0e7e8f/5000",
			ReadOffset:   4321,
		})
		require.NoError(t, err)
		require.Equal(t, data[4321:], received)

		// If decompression is needed and fails, an error is
		// returned instead of malformed data.
		corrupted := append([]byte(nil), compressed...)
		for i := 12; i < len(corrupted); i++ {
			corrupted[i] ^= 0xff
		}
		for _, request := range []*bytestream.ReadRequest{
			{ResourceName: "fedora28/compressed-blobs/zstd/f2e3f6aeb3cd1ea1b1b8ea6e3d0e7e8f/5000", ReadOffset: 4321},
			{ResourceName: "fedora28/blobs/f2e3f6aeb3cd1ea1b1b8ea6e3d0e7e8f/5000"},
		} {
			expectGet(corrupted)
			_, err = recvAll(request)
			require.Equal(t, codes.Internal, status.Code(err))
		}
	})

	t.Run("ReadNonexistentBlob", func(t *testing.T) {
		digest1 := digest.MustNewDigest("fedora28", remoteexecution.DigestFunction_MD5, "09f34d28e9c8bb445ec996388968a9e8", 7)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("fedora28")).Return(singleChunkParameters, nil)
		chunkStorage.EXPECT().Get(gomock.Any(), digest1).Return(nil, status.Error(codes.NotFound, "Blob not found"))

		req, err := client.Read(ctx, &bytestream.ReadRequest{
			ResourceName: "///fedora28//blobs/09f34d28e9c8bb445ec996388968a9e8/////7/",
		})
		require.NoError(t, err)
		_, err = req.Recv()
		testutil.RequireEqualStatus(t, status.Error(codes.NotFound, "Blob not found"), err)
	})

	t.Run("WriteMissingInitialRequest", func(t *testing.T) {
		// The client must send at least one ReadRequest.
		stream, err := client.Write(ctx)
		require.NoError(t, err)
		_, err = stream.CloseAndRecv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Client closed stream without sending an initial request"), err)
	})

	t.Run("WriteBadResourceName", func(t *testing.T) {
		// Attempt to write to a bad resource name.
		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "This is an incorrect resource name",
			Data:         []byte("Bleep bloop!"),
		}))
		_, err = stream.CloseAndRecv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Invalid resource naming scheme"), err)
	})

	t.Run("WriteSuccessEmptyInstance", func(t *testing.T) {
		// Attempt to write a blob without an instance name.
		digest1 := digest.MustNewDigest("", remoteexecution.DigestFunction_MD5, "581c1053f832a1c719fb6528a588ccfd", 14)
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		readerPutter.EXPECT().PutReader(gomock.Any(), digest1, gomock.Any(), singleChunkParameters).DoAndReturn(
			func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
				data, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, []byte("LaputanMachine"), data)
				return nil
			},
		)

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "uploads/7de747e0-ab6b-4d83-90cb-11989f84c473/blobs/581c1053f832a1c719fb6528a588ccfd/14",
			Data:         []byte("Laputan"),
		}))
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			Data:        []byte("Machine"),
			WriteOffset: 7,
			FinishWrite: true,
		}))
		response, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.Equal(t, int64(14), response.CommittedSize)
	})

	t.Run("WriteZSTDDecompression", func(t *testing.T) {
		// Test writing with ZSTD decompression.
		originalData := []byte("This is a test message that should be compressed with ZSTD for upload")

		encoder, err := zstd.NewWriter(nil)
		require.NoError(t, err)
		compressedData := encoder.EncodeAll(originalData, nil)
		encoder.Close()

		digestFunction := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
		generator := digestFunction.NewGenerator(int64(len(originalData)))
		generator.Write(originalData)
		actualDigest := generator.Sum()

		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		readerPutter.EXPECT().PutReader(gomock.Any(), actualDigest, gomock.Any(), singleChunkParameters).DoAndReturn(
			func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
				data, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, originalData, data)
				return nil
			},
		)

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "uploads/7de747e0-ab6b-4d83-90cb-11989f84c473/compressed-blobs/zstd/" + actualDigest.GetHashString() + "/" + fmt.Sprintf("%d", len(originalData)),
			Data:         compressedData,
			FinishWrite:  true,
		}))
		response, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.Equal(t, int64(len(compressedData)), response.CommittedSize)
	})

	t.Run("WriteZSTDDecompressionChunked", func(t *testing.T) {
		// Test writing with ZSTD decompression in multiple chunks.
		originalData := []byte("This is a longer test message that should be compressed with ZSTD and sent in multiple chunks to test streaming decompression")

		encoder, err := zstd.NewWriter(nil)
		require.NoError(t, err)
		compressedData := encoder.EncodeAll(originalData, nil)
		encoder.Close()

		digestFunction := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
		generator := digestFunction.NewGenerator(int64(len(originalData)))
		generator.Write(originalData)
		actualDigest := generator.Sum()

		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		readerPutter.EXPECT().PutReader(gomock.Any(), actualDigest, gomock.Any(), singleChunkParameters).DoAndReturn(
			func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
				data, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, originalData, data)
				return nil
			},
		)

		stream, err := client.Write(ctx)
		require.NoError(t, err)

		chunk1 := compressedData[:len(compressedData)/2]
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "uploads/7de747e0-ab6b-4d83-90cb-11989f84c473/compressed-blobs/zstd/" + actualDigest.GetHashString() + "/" + fmt.Sprintf("%d", len(originalData)),
			Data:         chunk1,
		}))

		chunk2 := compressedData[len(compressedData)/2:]
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			Data:        chunk2,
			WriteOffset: int64(len(chunk1)),
			FinishWrite: true,
		}))

		response, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.Equal(t, int64(len(compressedData)), response.CommittedSize)
	})

	t.Run("WriteZstdDecompressionLargeData", func(t *testing.T) {
		// Test writing large data with ZSTD decompression.
		originalData := make([]byte, 50000)
		for i := range originalData {
			originalData[i] = byte(i % 256)
		}

		encoder, err := zstd.NewWriter(nil)
		require.NoError(t, err)
		compressedData := encoder.EncodeAll(originalData, nil)
		encoder.Close()

		digestFunction := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
		generator := digestFunction.NewGenerator(int64(len(originalData)))
		generator.Write(originalData)
		actualDigest := generator.Sum()

		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		readerPutter.EXPECT().PutReader(gomock.Any(), actualDigest, gomock.Any(), singleChunkParameters).DoAndReturn(
			func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
				data, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, originalData, data)
				return nil
			},
		)

		stream, err := client.Write(ctx)
		require.NoError(t, err)

		chunkSize := 1000
		currentOffset := 0
		for currentOffset < len(compressedData) {
			endOffset := currentOffset + chunkSize
			if endOffset > len(compressedData) {
				endOffset = len(compressedData)
			}

			chunk := compressedData[currentOffset:endOffset]
			isLast := endOffset == len(compressedData)

			var req *bytestream.WriteRequest
			if currentOffset == 0 {
				req = &bytestream.WriteRequest{
					ResourceName: "uploads/7de747e0-ab6b-4d83-90cb-11989f84c473/compressed-blobs/zstd/" + actualDigest.GetHashString() + "/" + fmt.Sprintf("%d", len(originalData)),
					Data:         chunk,
					WriteOffset:  int64(currentOffset),
					FinishWrite:  isLast,
				}
			} else {
				req = &bytestream.WriteRequest{
					Data:        chunk,
					WriteOffset: int64(currentOffset),
					FinishWrite: isLast,
				}
			}

			require.NoError(t, stream.Send(req))
			currentOffset = endOffset
		}

		response, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.Equal(t, int64(len(compressedData)), response.CommittedSize)
	})

	t.Run("WriteZSTDInvalidData", func(t *testing.T) {
		// Test writing with invalid ZSTD data.
		invalidData := []byte("This is not valid ZSTD compressed data")

		// The decompressor fails while the blob is being chunked, so
		// nothing gets stored.
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		readerPutter.EXPECT().PutReader(gomock.Any(), gomock.Any(), gomock.Any(), singleChunkParameters).DoAndReturn(
			func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
				_, err := io.ReadAll(r)
				require.Error(t, err)
				return err
			},
		)

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "uploads/7de747e0-ab6b-4d83-90cb-11989f84c473/compressed-blobs/zstd/d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5/10",
			Data:         invalidData,
			FinishWrite:  true,
		}))
		_, err = stream.CloseAndRecv()
		require.Error(t, err)
	})

	t.Run("WriteZSTDEmptyData", func(t *testing.T) {
		// Test writing empty data with ZSTD decompression. The
		// empty blob is always present in storage, so the write
		// succeeds without reading the stream or contacting
		// storage.
		originalData := []byte{}

		encoder, err := zstd.NewWriter(nil)
		require.NoError(t, err)
		compressedData := encoder.EncodeAll(originalData, nil)
		encoder.Close()

		digestFunction := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
		generator := digestFunction.NewGenerator(int64(len(originalData)))
		generator.Write(originalData)
		actualDigest := generator.Sum()

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "uploads/7de747e0-ab6b-4d83-90cb-11989f84c473/compressed-blobs/zstd/" + actualDigest.GetHashString() + "/0",
			Data:         compressedData,
			FinishWrite:  true,
		}))
		response, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.Equal(t, int64(0), response.CommittedSize)
	})

	t.Run("WriteSuccessEmptyData", func(t *testing.T) {
		// Test writing empty data without compression. The empty
		// blob is always present in storage, so the write succeeds
		// without reading the stream or contacting storage.
		digestFunction := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
		actualDigest := digestFunction.NewGenerator(0).Sum()

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "uploads/7de747e0-ab6b-4d83-90cb-11989f84c473/blobs/" + actualDigest.GetHashString() + "/0",
			FinishWrite:  true,
		}))
		response, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.Equal(t, int64(0), response.CommittedSize)
	})

	t.Run("WriteEmptyBlobWithData", func(t *testing.T) {
		// Uploading data under a digest of size zero is invalid. The
		// stream is still read to completion to detect it.
		digestFunction := digest.MustNewFunction("", remoteexecution.DigestFunction_SHA256)
		actualDigest := digestFunction.NewGenerator(0).Sum()

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "uploads/7de747e0-ab6b-4d83-90cb-11989f84c473/blobs/" + actualDigest.GetHashString() + "/0",
			Data:         []byte("Hello"),
			FinishWrite:  true,
		}))
		_, err = stream.CloseAndRecv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Blob digest mismatch, blob is supposed to be 0 bytes"), err)
	})

	t.Run("WriteEmptyStreamError", func(t *testing.T) {
		// Test writing to an empty stream.
		stream, err := client.Write(ctx)
		require.NoError(t, err)
		_, err = stream.CloseAndRecv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Client closed stream without sending an initial request"), err)
	})

	t.Run("WriteSuccessWithoutFinish", func(t *testing.T) {
		// Attempt to write without finishing properly. The chunking of
		// the blob aborts while reading the stream, so nothing gets
		// stored.
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), digest.EmptyInstanceName).Return(singleChunkParameters, nil)
		readerPutter.EXPECT().PutReader(gomock.Any(), gomock.Any(), gomock.Any(), singleChunkParameters).DoAndReturn(
			func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
				_, err := io.ReadAll(r)
				require.Error(t, err)
				return err
			},
		)

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "uploads/497a9982-9d2a-4a29-95b8-28bd971bce1d/blobs/f10e562d8825ec2e17e0d9f58646f8084a658cfa/6",
			Data:         []byte("Foo"),
		}))
		_, err = stream.CloseAndRecv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Client closed stream without finishing write"), err)
	})

	t.Run("WriteFailFinishTwice", func(t *testing.T) {
		// Attempted to write while finishing twice. The chunking of the
		// blob aborts while reading the stream, so nothing gets stored.
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("fedora28")).Return(singleChunkParameters, nil)
		readerPutter.EXPECT().PutReader(gomock.Any(), gomock.Any(), gomock.Any(), singleChunkParameters).DoAndReturn(
			func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
				_, err := io.ReadAll(r)
				require.Error(t, err)
				return err
			},
		)

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "fedora28/uploads/d834d9c2-f3c9-4f30-a698-75fd4be9470d/blobs/cbd8f7984c654c25512e3d9241ae569f/3",
			Data:         []byte("Foo"),
			FinishWrite:  true,
		}))
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			Data:        []byte("Bar"),
			WriteOffset: 3,
			FinishWrite: true,
		}))
		_, err = stream.CloseAndRecv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Client closed stream twice"), err)
	})

	t.Run("WriteFailBadOffset", func(t *testing.T) {
		// Attempted to write with a bad write offset. The chunking of
		// the blob aborts while reading the stream, so nothing gets
		// stored.
		cdcParametersFetcher.EXPECT().FetchCDCParameters(gomock.Any(), mustNewInstanceName("windows10")).Return(singleChunkParameters, nil)
		readerPutter.EXPECT().PutReader(gomock.Any(), gomock.Any(), gomock.Any(), singleChunkParameters).DoAndReturn(
			func(ctx context.Context, d digest.Digest, r io.Reader, params *remoteexecution.RepMaxCdcParams) error {
				_, err := io.ReadAll(r)
				require.Error(t, err)
				return err
			},
		)

		stream, err := client.Write(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			ResourceName: "windows10/uploads/d834d9c2-f3c9-4f30-a698-75fd4be9470d/blobs/68e109f0f40ca72a15e05cc22786f8e6/10",
			Data:         []byte("Hello"),
		}))
		require.NoError(t, stream.Send(&bytestream.WriteRequest{
			Data:        []byte("World"),
			WriteOffset: 4,
			FinishWrite: true,
		}))
		_, err = stream.CloseAndRecv()
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Attempted to write at offset 4, while 5 was expected"), err)
	})

	t.Run("QueryWriteStatus", func(t *testing.T) {
		_, err := client.QueryWriteStatus(ctx, &bytestream.QueryWriteStatusRequest{
			ResourceName: "windows10/uploads/d834d9c2-f3c9-4f30-a698-75fd4be9470d/blobs/68e109f0f40ca72a15e05cc22786f8e6/10",
		})
		testutil.RequireEqualStatus(t, status.Error(codes.Unimplemented, "This service does not support querying write status"), err)
	})
}

func mustNewInstanceName(name string) digest.InstanceName {
	instanceName, err := digest.NewInstanceName(name)
	if err != nil {
		panic(err)
	}
	return instanceName
}
