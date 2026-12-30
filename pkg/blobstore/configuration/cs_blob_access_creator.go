package configuration

import (
	"context"
	"net/http"
	"sync"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/chunk"
	"github.com/buildbarn/bb-storage/pkg/blobstore/coder"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcclients"
	"github.com/buildbarn/bb-storage/pkg/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/blobstore/referenceexpanding"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/cloud/aws"
	"github.com/buildbarn/bb-storage/pkg/cloud/gcp"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/grpc"
	http_client "github.com/buildbarn/bb-storage/pkg/http/client"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"cloud.google.com/go/storage"
)

type unconfiguredCSCapabilitiesProvider struct{}

func (unconfiguredCSCapabilitiesProvider) GetCapabilities(ctx context.Context, instanceName digest.InstanceName) (*remoteexecution.ServerCapabilities, error) {
	return nil, status.Error(codes.Internal, "Chunk Storage backend was asked to serve capabilities but does not specify RepMaxCDC parameters")
}

type csBlobAccessCreator struct {
	csBlobReplicatorCreator

	maximumMessageSizeBytes int
}

// NewCSBlobAccessCreator creates a BlobAccessCreator that can be
// provided to NewBlobAccessFromConfiguration() to construct a
// BlobAccess that is suitable for accessing the Chunk Storage.
func NewCSBlobAccessCreator(grpcClientFactory grpc.ClientFactory, maximumMessageSizeBytes int) BlobAccessCreator[*chunk.Chunk] {
	return &csBlobAccessCreator{
		csBlobReplicatorCreator: csBlobReplicatorCreator{
			grpcClientFactory: grpcClientFactory,
		},
		maximumMessageSizeBytes: maximumMessageSizeBytes,
	}
}

func (csBlobAccessCreator) GetBaseDigestKeyFormat() digest.KeyFormat {
	return digest.KeyWithoutInstance
}

func (csBlobAccessCreator) GetDefaultCapabilitiesProvider(chunkingParameters *remoteexecution.RepMaxCdcParams) (capabilities.Provider, error) {
	if chunkingParameters == nil {
		// A backend used only as e.g. a read cache doesn't need
		// chunking parameters. Return a provider that returns an error
		// if queried at runtime.
		return unconfiguredCSCapabilitiesProvider{}, nil
	}
	if chunkingParameters.MinChunkSizeBytes < 64 {
		return nil, status.Errorf(codes.InvalidArgument, "Chunking parameters must have a minimum chunk size of at least 64 bytes, got %d", chunkingParameters.MinChunkSizeBytes)
	}
	if chunkingParameters.MinChunkSizeBytes > capabilities.LargestAcceptableMinChunkSizeBytes {
		return nil, status.Errorf(codes.InvalidArgument, "Min chunk size of %d bytes larger than maximum of %d bytes", chunkingParameters.MinChunkSizeBytes, capabilities.LargestAcceptableMinChunkSizeBytes)
	}
	if chunkingParameters.HorizonSizeBytes > capabilities.LargestAcceptableHorizonSizeBytes {
		return nil, status.Errorf(codes.InvalidArgument, "Horizon size of %d bytes larger than maximum of %d bytes", chunkingParameters.HorizonSizeBytes, capabilities.LargestAcceptableHorizonSizeBytes)
	}
	return capabilities.NewStaticProvider(&remoteexecution.ServerCapabilities{
		CacheCapabilities: &remoteexecution.CacheCapabilities{
			DigestFunctions:   digest.SupportedDigestFunctions,
			SplitBlobSupport:  true,
			SpliceBlobSupport: true,
			RepMaxCdcParams:   chunkingParameters,
		},
	}), nil
}

func (csBlobAccessCreator) GetBinaryCoder() coder.Coder[*chunk.Chunk, []byte] {
	return coder.NewChunkCoder()
}

func (csBlobAccessCreator) NewBlockListGrowthPolicy(currentBlocks, newBlocks int) (local.BlockListGrowthPolicy, error) {
	return local.NewImmutableBlockListGrowthPolicy(currentBlocks, newBlocks), nil
}

func (bac *csBlobAccessCreator) NewHierarchicalInstanceNamesLocalBlobAccess(keyLocationMap local.KeyLocationMap, blockReferenceResolver local.BlockReferenceResolver, locationBlobMap local.LocationBlobMap, globalLock *sync.RWMutex, capabilitiesProvider capabilities.Provider) (blobstore.BlobAccess[*chunk.Chunk], error) {
	return local.NewHierarchicalCSBlobAccess(keyLocationMap, blockReferenceResolver, locationBlobMap, globalLock, capabilitiesProvider, bac.GetBinaryCoder()), nil
}

func (bac *csBlobAccessCreator) NewCustomBlobAccess(terminationGroup program.Group, configuration *pb.BlobAccessConfiguration, nestedCreator NestedBlobAccessCreator[*chunk.Chunk]) (BlobAccessInfo[*chunk.Chunk], string, error) {
	switch backend := configuration.Backend.(type) {
	case *pb.BlobAccessConfiguration_Grpc:
		grpc := backend.Grpc
		client, err := bac.grpcClientFactory.NewClientFromConfiguration(grpc.Client, terminationGroup)
		if err != nil {
			return BlobAccessInfo[*chunk.Chunk]{}, "", err
		}
		ba := grpcclients.NewCSBlobAccess(client, backend.Grpc.EnableCompression)
		// TODO: Should we provide a configuration option, so
		// that digest.KeyWithoutInstance can be used?
		return BlobAccessInfo[*chunk.Chunk]{
			BlobAccess:      ba,
			DigestKeyFormat: digest.KeyWithInstance,
		}, "grpc", nil
	case *pb.BlobAccessConfiguration_ReferenceExpanding:
		// The backend used by ReferenceExpandingBlobAccess is
		// an Indirect Content Addressable Storage (ICAS). This
		// backend stores Reference messages that point to the
		// location of a blob, not the blobs themselves. Create
		// a new BlobAccessCreator to ensure data is loaded
		// properly.
		indirectContentAddressableStorage, err := NewBlobAccessFromConfiguration(
			terminationGroup,
			backend.ReferenceExpanding.IndirectContentAddressableStorage,
			NewICASBlobAccessCreator(
				bac.grpcClientFactory,
				bac.maximumMessageSizeBytes,
			),
		)
		if err != nil {
			return BlobAccessInfo[*chunk.Chunk]{}, "", err
		}

		var contentAddressableStorageInfo ContentAddressableStorageInfo
		// TODO: if ContentAddressableStorage is nil, handle it gracefully
		// (e.g., return Unimplemented when a CAS reference is requested)
		// instead of leaving contentAddressableStorageInfo zero-valued.
		if backend.ReferenceExpanding.ContentAddressableStorage != nil {
			contentAddressableStorageInfo, err = NewCASFromConfiguration(terminationGroup, backend.ReferenceExpanding.ContentAddressableStorage, bac.grpcClientFactory, bac.maximumMessageSizeBytes)
			if err != nil {
				return BlobAccessInfo[*chunk.Chunk]{}, "", err
			}
		}

		awsConfig, err := aws.NewConfigFromConfiguration(backend.ReferenceExpanding.AwsSession, "S3ReferenceExpandingBlobAccess")
		if err != nil {
			return BlobAccessInfo[*chunk.Chunk]{}, "", util.StatusWrap(err, "Failed to create AWS config")
		}

		roundTripper, err := http_client.NewRoundTripperFromConfiguration(backend.ReferenceExpanding.HttpClient)
		if err != nil {
			return BlobAccessInfo[*chunk.Chunk]{}, "", util.StatusWrap(err, "Failed to create HTTP client")
		}

		var gcsClient gcp.StorageClient
		if gcpClientOptions := backend.ReferenceExpanding.GcpClientOptions; gcpClientOptions != nil {
			clientOptions, err := gcp.NewClientOptionsFromConfiguration(gcpClientOptions, "GCSReferenceExpandingBlobAccess")
			if err != nil {
				return BlobAccessInfo[*chunk.Chunk]{}, "", util.StatusWrap(err, "Failed to create GCP client options")
			}
			client, err := storage.NewClient(context.Background(), clientOptions...)
			if err != nil {
				return BlobAccessInfo[*chunk.Chunk]{}, "", util.StatusWrap(err, "Failed to create GCS client")
			}
			gcsClient = gcp.NewWrappedStorageClient(client)
		}

		return BlobAccessInfo[*chunk.Chunk]{
			BlobAccess: referenceexpanding.NewReferenceExpandingBlobAccess(
				indirectContentAddressableStorage.BlobAccess,
				contentAddressableStorageInfo.ReadInfo,
				&http.Client{
					Transport: http_client.NewMetricsRoundTripper(roundTripper, "HTTPReferenceExpandingBlobAccess"),
				},
				s3.NewFromConfig(awsConfig),
				gcsClient,
				bac.maximumMessageSizeBytes,
			),
			DigestKeyFormat: indirectContentAddressableStorage.DigestKeyFormat,
		}, "reference_expanding", nil
	default:
		return BlobAccessInfo[*chunk.Chunk]{}, "", status.Error(codes.InvalidArgument, "Configuration did not contain a supported storage backend")
	}
}

func (csBlobAccessCreator) WrapTopLevelBlobAccess(blobAccess blobstore.BlobAccess[*chunk.Chunk]) blobstore.BlobAccess[*chunk.Chunk] {
	return blobAccess
}
