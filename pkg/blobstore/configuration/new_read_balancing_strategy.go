package configuration

import (
	"github.com/buildbarn/bb-storage/pkg/blobstore/mirrored"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func NewReadBalancingStrategyFromConfiguration(configuration *pb.MirroredBlobAccessConfiguration_ReadBalancingStrategy) (mirrored.ReadBalancingStrategy, error) {
	if configuration == nil {
		return mirrored.NewWeightedReadBalancingStrategy(1, 1), nil
	}
	switch kind := configuration.Kind.(type) {
	case *pb.MirroredBlobAccessConfiguration_ReadBalancingStrategy_Weighted_:
		backendAWeight, backendBWeight := kind.Weighted.BackendAWeight, kind.Weighted.BackendBWeight
		if backendAWeight == 0 && backendBWeight == 0 {
			return nil, status.Error(codes.InvalidArgument, "At least one backend weight must be non-zero")
		}
		return mirrored.NewWeightedReadBalancingStrategy(backendAWeight, backendBWeight), nil
	default:
		return nil, status.Error(codes.InvalidArgument, "Unsupported read balancing strategy")
	}
}
