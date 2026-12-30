package configuration

import (
	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunkmappingvalidating"
	"github.com/buildbarn/bb-storage/pkg/blobstore/coder"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcclients"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/cas"
	"github.com/buildbarn/bb-storage/pkg/cas/reader"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
)

type cmsBlobAccessCreator struct {
	protoBlobAccessCreator[chunk.Mapping]
	protoBlobReplicatorCreator[chunk.Mapping]

	chunkStorage         *BlobAccessInfo[*chunk.Chunk]
	cdcParametersFetcher capabilities.CDCParametersFetcher
	chunkBytesReader     reader.Reader[[]byte]
	grpcClientFactory    grpc.ClientFactory
}

// NewCMSBlobAccessCreator creates a BlobAccessCreator that can be
// provided to NewBlobAccessFromConfiguration() to construct a
// BlobAccess that is suitable for querying for chunk mapping.
func NewCMSBlobAccessCreator(chunkStorage *BlobAccessInfo[*chunk.Chunk], cdcParametersFetcher capabilities.CDCParametersFetcher, chunkBytesReader reader.Reader[[]byte], grpcClientFactory grpc.ClientFactory) BlobAccessCreator[chunk.Mapping] {
	return &cmsBlobAccessCreator{
		chunkStorage:         chunkStorage,
		cdcParametersFetcher: cdcParametersFetcher,
		chunkBytesReader:     chunkBytesReader,
		grpcClientFactory:    grpcClientFactory,
	}
}

func (cmsBlobAccessCreator) GetStorageTypeName() string {
	return "cms"
}

func (cmsBlobAccessCreator) GetDefaultCapabilitiesProvider(*remoteexecution.RepMaxCdcParams) (capabilities.Provider, error) {
	return nil, nil
}

func (cmsBlobAccessCreator) GetBinaryCoder() coder.Coder[chunk.Mapping, []byte] {
	c := coder.NewChunkMappingCoder( /* prevalidated = */ true)
	return coder.JoinCoders(c, coder.NewSHA256SuffixCoder())
}

func (bac *cmsBlobAccessCreator) NewCustomBlobAccess(terminationGroup program.Group, configuration *pb.BlobAccessConfiguration, nestedCreator NestedBlobAccessCreator[chunk.Mapping]) (BlobAccessInfo[chunk.Mapping], string, error) {
	switch backend := configuration.Backend.(type) {
	case *pb.BlobAccessConfiguration_ChunkMappingValidating:
		base, err := nestedCreator.NewNestedBlobAccess(backend.ChunkMappingValidating.Backend, bac)
		if err != nil {
			return BlobAccessInfo[chunk.Mapping]{}, "", err
		}
		return BlobAccessInfo[chunk.Mapping]{
			BlobAccess: chunkmappingvalidating.NewChunkMappingValidatingBlobAccess(
				base.BlobAccess,
				bac.chunkStorage.BlobAccess,
				bac.cdcParametersFetcher,
				bac.chunkBytesReader,
				cas.NewReaderPutter(bac.chunkStorage.BlobAccess, base.BlobAccess),
			),
			DigestKeyFormat: base.DigestKeyFormat.Combine(bac.chunkStorage.DigestKeyFormat),
		}, "chunk_mapping_validating", nil

	case *pb.BlobAccessConfiguration_Grpc:
		grpc := backend.Grpc
		client, err := bac.grpcClientFactory.NewClientFromConfiguration(grpc.Client, terminationGroup)
		if err != nil {
			return BlobAccessInfo[chunk.Mapping]{}, "", err
		}
		ba := grpcclients.NewCMSBlobAccess(client)
		return BlobAccessInfo[chunk.Mapping]{
			BlobAccess:      ba,
			DigestKeyFormat: digest.KeyWithInstance,
		}, "grpc", nil

	default:
		return newProtoCustomBlobAccess(configuration, nestedCreator, bac)
	}
}

func (cmsBlobAccessCreator) WrapTopLevelBlobAccess(blobAccess blobstore.BlobAccess[chunk.Mapping]) blobstore.BlobAccess[chunk.Mapping] {
	return blobAccess
}
