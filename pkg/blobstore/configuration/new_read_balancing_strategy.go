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

func NewReadBalancingStrategyFromConfiguration(configuration *pb.MirroredBlobAccessConfiguration_ReadBalancingStrategy) (mirrored.ReadBalancingStrategy, error) {
	if configuration == nil {
		return mirrored.NewRoundRobinReadBalancingStrategy(), nil
	}
	switch kind := configuration.Kind.(type) {
	case *pb.MirroredBlobAccessConfiguration_ReadBalancingStrategy_RoundRobin:
		return mirrored.NewRoundRobinReadBalancingStrategy(), nil
	case *pb.MirroredBlobAccessConfiguration_ReadBalancingStrategy_LatencyBased_:
		adaptationPeriod := kind.LatencyBased.AdaptationPeriod
		if err := adaptationPeriod.CheckValid(); err != nil {
			return nil, util.StatusWrapWithCode(err, codes.InvalidArgument, "Invalid adaptation period")
		}
		if adaptationPeriod.AsDuration() <= 0 {
			return nil, status.Error(codes.InvalidArgument, "Adaptation period must be positive")
		}
		return mirrored.NewLatencyBasedReadBalancingStrategy(clock.SystemClock, random.FastThreadSafeGenerator, adaptationPeriod.AsDuration()), nil
	default:
		return nil, status.Error(codes.InvalidArgument, "Unsupported read balancing strategy")
	}
}
