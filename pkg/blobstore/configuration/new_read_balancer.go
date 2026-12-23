package configuration

import (
	"github.com/buildbarn/bb-storage/pkg/blobstore/mirrored"
	"github.com/buildbarn/bb-storage/pkg/clock"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/buildbarn/bb-storage/pkg/random"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewReadBalancerFromConfiguration creates a ReadBalancer for
// MirroredBlobAccess based on options specified in a configuration message.
// Reads are balanced round-robin if no configuration is provided.
func NewReadBalancerFromConfiguration(configuration *pb.MirroredBlobAccessConfiguration_ReadBalancingStrategy) (mirrored.ReadBalancer, error) {
	if configuration == nil {
		return mirrored.NewRoundRobinReadBalancer(), nil
	}
	switch kind := configuration.Kind.(type) {
	case *pb.MirroredBlobAccessConfiguration_ReadBalancingStrategy_RoundRobin:
		return mirrored.NewRoundRobinReadBalancer(), nil
	case *pb.MirroredBlobAccessConfiguration_ReadBalancingStrategy_LatencyBased_:
		adaptationPeriod := kind.LatencyBased.AdaptationPeriod
		if err := adaptationPeriod.CheckValid(); err != nil {
			return nil, util.StatusWrapWithCode(err, codes.InvalidArgument, "Invalid adaptation period")
		}
		if adaptationPeriod.AsDuration() <= 0 {
			return nil, status.Error(codes.InvalidArgument, "Adaptation period must be positive")
		}
		return mirrored.NewLatencyBasedReadBalancer(clock.SystemClock, random.FastThreadSafeGenerator, adaptationPeriod.AsDuration()), nil
	default:
		return nil, status.Error(codes.InvalidArgument, "Unsupported read balancing strategy")
	}
}
