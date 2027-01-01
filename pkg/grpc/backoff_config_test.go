package grpc_test

import (
	"testing"
	"time"

	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	configuration "github.com/buildbarn/bb-storage/pkg/proto/configuration/grpc"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestNewBackoffConfigFromConfiguration(t *testing.T) {
	t.Run("Defaults", func(t *testing.T) {
		config, err := bb_grpc.NewBackoffConfigFromConfiguration(&configuration.ClientConnectionBackoffConfiguration{})
		require.NoError(t, err)
		require.Equal(t, backoff.DefaultConfig, config)
	})

	t.Run("AllOptions", func(t *testing.T) {
		config, err := bb_grpc.NewBackoffConfigFromConfiguration(&configuration.ClientConnectionBackoffConfiguration{
			BaseDelay: durationpb.New(500 * time.Millisecond),
			MaxDelay:  durationpb.New(5 * time.Second),
		})
		require.NoError(t, err)
		require.Equal(t, backoff.Config{
			BaseDelay:  500 * time.Millisecond,
			Multiplier: backoff.DefaultConfig.Multiplier,
			Jitter:     backoff.DefaultConfig.Jitter,
			MaxDelay:   5 * time.Second,
		}, config)
	})

	for name, tc := range map[string]struct {
		config *configuration.ClientConnectionBackoffConfiguration
		err    error
	}{
		"ZeroBaseDelay": {
			config: &configuration.ClientConnectionBackoffConfiguration{BaseDelay: &durationpb.Duration{}},
			err:    status.Error(codes.InvalidArgument, "Base delay is 0s, while it must be positive"),
		},
		"MaxDelayBelowBaseDelay": {
			config: &configuration.ClientConnectionBackoffConfiguration{MaxDelay: durationpb.New(500 * time.Millisecond)},
			err:    status.Error(codes.InvalidArgument, "Base delay is 1s, which exceeds the maximum delay of 500ms"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := bb_grpc.NewBackoffConfigFromConfiguration(tc.config)
			testutil.RequireEqualStatus(t, tc.err, err)
		})
	}

	for name, tc := range map[string]struct {
		config *configuration.ClientConnectionBackoffConfiguration
		prefix string
	}{
		"InvalidBaseDelay": {
			config: &configuration.ClientConnectionBackoffConfiguration{BaseDelay: &durationpb.Duration{Nanos: -1, Seconds: 1}},
			prefix: "Failed to parse base delay: ",
		},
		"InvalidMaxDelay": {
			config: &configuration.ClientConnectionBackoffConfiguration{MaxDelay: &durationpb.Duration{Nanos: -1, Seconds: 1}},
			prefix: "Failed to parse maximum delay: ",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := bb_grpc.NewBackoffConfigFromConfiguration(tc.config)
			testutil.RequirePrefixedStatus(t, status.Error(codes.Unknown, tc.prefix), err)
		})
	}
}
