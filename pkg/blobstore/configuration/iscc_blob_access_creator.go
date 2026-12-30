package configuration

import (
	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/coder"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcclients"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/buildbarn/bb-storage/pkg/proto/iscc"
)

type isccBlobAccessCreator struct {
	protoBlobAccessCreator[*iscc.PreviousExecutionStats]
	protoBlobReplicatorCreator[*iscc.PreviousExecutionStats]

	grpcClientFactory       grpc.ClientFactory
	maximumMessageSizeBytes int
}

// NewISCCBlobAccessCreator creates a BlobAccessCreator that can be
// provided to NewBlobAccessFromConfiguration() to construct a
// BlobAccess that is suitable for accessing the Initial Size Class
// Cache.
func NewISCCBlobAccessCreator(grpcClientFactory grpc.ClientFactory, maximumMessageSizeBytes int) BlobAccessCreator[*iscc.PreviousExecutionStats] {
	return &isccBlobAccessCreator{
		grpcClientFactory:       grpcClientFactory,
		maximumMessageSizeBytes: maximumMessageSizeBytes,
	}
}

func (isccBlobAccessCreator) GetStorageTypeName() string {
	return "iscc"
}

func (isccBlobAccessCreator) GetDefaultCapabilitiesProvider(*remoteexecution.RepMaxCdcParams) (capabilities.Provider, error) {
	return nil, nil
}

func (isccBlobAccessCreator) GetBinaryCoder() coder.Coder[*iscc.PreviousExecutionStats, []byte] {
	c := coder.NewProtoCoder[iscc.PreviousExecutionStats]()
	return coder.JoinCoders(c, coder.NewSHA256SuffixCoder())
}

func (bac *isccBlobAccessCreator) NewCustomBlobAccess(terminationGroup program.Group, configuration *pb.BlobAccessConfiguration, nestedCreator NestedBlobAccessCreator[*iscc.PreviousExecutionStats]) (BlobAccessInfo[*iscc.PreviousExecutionStats], string, error) {
	switch backend := configuration.Backend.(type) {
	case *pb.BlobAccessConfiguration_Grpc:
		client, err := bac.grpcClientFactory.NewClientFromConfiguration(backend.Grpc.Client, terminationGroup)
		if err != nil {
			return BlobAccessInfo[*iscc.PreviousExecutionStats]{}, "", err
		}
		return BlobAccessInfo[*iscc.PreviousExecutionStats]{
			BlobAccess:      grpcclients.NewISCCBlobAccess(client, bac.maximumMessageSizeBytes),
			DigestKeyFormat: digest.KeyWithInstance,
		}, "grpc", nil
	default:
		return newProtoCustomBlobAccess(configuration, nestedCreator, bac)
	}
}

func (isccBlobAccessCreator) WrapTopLevelBlobAccess(blobAccess blobstore.BlobAccess[*iscc.PreviousExecutionStats]) blobstore.BlobAccess[*iscc.PreviousExecutionStats] {
	return blobAccess
}
