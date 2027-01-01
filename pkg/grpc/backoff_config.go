package grpc

import (
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewBackoffConfigFromConfiguration creates a gRPC backoff
// configuration based on options specified in a configuration file.
// Options that are not set use gRPC's defaults.
func NewBackoffConfigFromConfiguration(config *configuration.ClientConnectionBackoffConfiguration) (backoff.Config, error) {
	backoffConfig := backoff.DefaultConfig
	if d := config.BaseDelay; d != nil {
		if err := d.CheckValid(); err != nil {
			return backoff.Config{}, util.StatusWrap(err, "Failed to parse base delay")
		}
		backoffConfig.BaseDelay = d.AsDuration()
	}
	if d := config.MaxDelay; d != nil {
		if err := d.CheckValid(); err != nil {
			return backoff.Config{}, util.StatusWrap(err, "Failed to parse maximum delay")
		}
		backoffConfig.MaxDelay = d.AsDuration()
	}

	if backoffConfig.BaseDelay <= 0 {
		return backoff.Config{}, status.Errorf(codes.InvalidArgument, "Base delay is %s, while it must be positive", backoffConfig.BaseDelay)
	}
	if backoffConfig.BaseDelay > backoffConfig.MaxDelay {
		return backoff.Config{}, status.Errorf(codes.InvalidArgument, "Base delay is %s, which exceeds the maximum delay of %s", backoffConfig.BaseDelay, backoffConfig.MaxDelay)
	}
	return backoffConfig, nil
}
