package cas

import (
	"bytes"
	"context"

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/protobuf/proto"
)

// Replicator replicates blobs from a source Content Addressable Storage
// (CAS) to a sink CAS.
type Replicator interface {
	// Replicate blobs from the set of digests.
	Replicate(ctx context.Context, digests digest.Set) error
}

type replicator struct {
	sinkReaderPutter          ReaderPutter
	sourceChunkBytesReader    reader.Reader[[]byte]
	sourceChunkMappingStorage blobstore.BlobAccess[chunk.Mapping]
	sourceChunkMappingFetcher chunk.MappingFetcher
	sourceCdcParamsFetcher    capabilities.CDCParametersFetcher
	sinkChunkStorage          blobstore.BlobAccess[*chunk.Chunk]
	sinkChunkMappingStorage   blobstore.BlobAccess[chunk.Mapping]
	sinkCdcParamsFetcher      capabilities.CDCParametersFetcher
	instanceName              digest.InstanceName
}

// NewReplicator creates a Replicator that copies blobs from a source
// CAS, consisting of a Chunk Storage (CS) and Chunk Mapping Storage (CMS),
// to a sink CAS.
func NewReplicator(
	sinkReaderPutter ReaderPutter,
	sourceChunkBytesReader reader.Reader[[]byte],
	sourceChunkMappingStorage blobstore.BlobAccess[chunk.Mapping],
	sourceChunkMappingFetcher chunk.MappingFetcher,
	sourceCdcParamsFetcher capabilities.CDCParametersFetcher,
	sinkChunkStorage blobstore.BlobAccess[*chunk.Chunk],
	sinkChunkMappingStorage blobstore.BlobAccess[chunk.Mapping],
	sinkCdcParamsFetcher capabilities.CDCParametersFetcher,
	instanceName digest.InstanceName,
) Replicator {
	return &replicator{
		sinkReaderPutter:          sinkReaderPutter,
		sourceChunkBytesReader:    sourceChunkBytesReader,
		sourceChunkMappingStorage: sourceChunkMappingStorage,
		sourceChunkMappingFetcher: sourceChunkMappingFetcher,
		sourceCdcParamsFetcher:    sourceCdcParamsFetcher,
		sinkChunkStorage:          sinkChunkStorage,
		sinkChunkMappingStorage:   sinkChunkMappingStorage,
		sinkCdcParamsFetcher:      sinkCdcParamsFetcher,
		instanceName:              instanceName,
	}
}

func (r *replicator) Replicate(ctx context.Context, digests digest.Set) error {
	sourceParams, err := r.sourceCdcParamsFetcher.FetchCDCParameters(ctx, r.instanceName)
	if err != nil {
		return util.StatusWrap(err, "Could not determine source chunking parameters")
	}
	sinkParams, err := r.sinkCdcParamsFetcher.FetchCDCParameters(ctx, r.instanceName)
	if err != nil {
		return util.StatusWrap(err, "Could not determine sink chunking parameters")
	}

	missing, err := FindMissing(ctx, r.sinkChunkStorage, r.sinkChunkMappingStorage, sinkParams, digests)
	if err != nil {
		return util.StatusWrap(err, "Failed to determine which blobs to replicate")
	}

	if missing.Empty() {
		return nil
	}

	sameChunking := proto.Equal(sourceParams, sinkParams)
	for _, blobDigest := range missing.Items() {
		if !sameChunking || IsSingleChunk(sourceParams, blobDigest) {
			// A source mapping can only be reused with identical
			// chunking parameters. Otherwise the sink may split
			// individual source chunks into smaller chunks, leaving
			// the original mapping pointing at absent chunks.
			// Stream the blob through the sink's chunker instead.
			blobReader, err := GetReader(ctx, r.sourceChunkBytesReader, r.sourceChunkMappingFetcher, sourceParams, blobDigest, 0)
			if err != nil {
				return util.StatusWrapf(err, "Failed to fetch blob %s from source", blobDigest.String())
			}
			if err := r.sinkReaderPutter.PutReader(ctx, blobDigest, blobReader, sinkParams); err != nil {
				return util.StatusWrapf(err, "Failed to replicate blob %s", blobDigest.String())
			}
			continue
		}
		chunkMapping, err := r.sourceChunkMappingFetcher.FetchChunkMapping(ctx, blobDigest)
		if err != nil {
			return util.StatusWrapf(err, "Failed to fetch chunks for digest %s", blobDigest.String())
		}
		chunkDigestsBuilder := digest.NewSetBuilder(chunkMapping.Length())
		for i := range chunkMapping.Length() {
			chunkDigestsBuilder.Add(chunkMapping.GetDigestAtIndex(blobDigest.GetInstanceName(), i))
		}
		missingChunks, err := FindMissing(ctx, r.sinkChunkStorage, r.sinkChunkMappingStorage, sinkParams, chunkDigestsBuilder.Build())
		if err != nil {
			return util.StatusWrap(err, "Failed to determine which missing chunks were missing")
		}
		for _, chunkDigest := range missingChunks.Items() {
			data, err := r.sourceChunkBytesReader.Read(ctx, chunkDigest)
			if err != nil {
				return util.StatusWrapf(err, "Failed to fetch chunk %s of blob %s from source", chunkDigest.String(), blobDigest.String())
			}
			err = r.sinkReaderPutter.PutReaderAt(ctx, chunkDigest, bytes.NewReader(data), sinkParams)
			if err != nil {
				return util.StatusWrapf(err, "Failed to replicate chunk %s of blob %s to sink", chunkDigest.String(), blobDigest.String())
			}
		}
		if err := r.sinkChunkMappingStorage.Put(ctx, blobDigest, chunkMapping); err != nil {
			return util.StatusWrapf(err, "Failed to save chunk mapping for blob %s to sink", blobDigest.String())
		}
	}
	return nil
}
