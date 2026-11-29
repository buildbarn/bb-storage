package configuration

import (
	"context"
	"testing"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/blobstore/spanner"
	"github.com/buildbarn/bb-storage/pkg/capabilities"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.uber.org/mock/gomock"
)

func validSpannerConfig() *pb.SpannerBlobAccessConfiguration {
	return &pb.SpannerBlobAccessConfiguration{
		DatabaseName:                "projects/test-proj/instances/test-inst/databases/test-db",
		TableName:                   "CS_Blobs",
		ExpirationTime:              durationpb.New(14 * 24 * time.Hour),
		MinimumRefreshInterval:      durationpb.New(7 * 24 * time.Hour),
		MaximumConcurrentRefreshes:  16,
		MaximumFindMissingBatchSize: 1000,
	}
}

func TestSpannerBlobAccessConfigurationValidation(t *testing.T) {
	ctrl := gomock.NewController(t)
	grpcClientFactory := mock.NewMockClientFactory(ctrl)
	csCreator := NewCSBlobAccessCreator(grpcClientFactory, 1024*1024)
	acCreator := NewACBlobAccessCreator(nil, grpcClientFactory, 1024*1024)

	invalidCases := []struct {
		name      string
		mutate    func(*pb.SpannerBlobAccessConfiguration)
		useAC     bool
		errSubstr string
	}{
		{
			name:      "EmptyDatabaseName",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.DatabaseName = "" },
			errSubstr: "Spanner database name not specified",
		},
		{
			name:      "EmptyTableName",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.TableName = "" },
			errSubstr: "Invalid Spanner table name",
		},
		{
			name:      "InvalidTableNameSQLInjection",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.TableName = "CS_Blobs; DROP TABLE CS_Blobs" },
			errSubstr: "Invalid Spanner table name",
		},
		{
			name:      "InvalidTableNameLeadingDigit",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.TableName = "123_Blobs" },
			errSubstr: "Invalid Spanner table name",
		},
		{
			name:      "MissingExpirationTime",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.ExpirationTime = nil },
			errSubstr: "Invalid Spanner expiration time",
		},
		{
			name:      "ZeroExpirationTime",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.ExpirationTime = durationpb.New(0) },
			errSubstr: "Spanner expiration time must be positive",
		},
		{
			name:      "NegativeExpirationTime",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.ExpirationTime = durationpb.New(-time.Second) },
			errSubstr: "Spanner expiration time must be positive",
		},
		{
			name:      "MissingMinimumRefreshInterval",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.MinimumRefreshInterval = nil },
			errSubstr: "Invalid Spanner minimum refresh interval",
		},
		{
			name:      "ZeroMinimumRefreshInterval",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.MinimumRefreshInterval = durationpb.New(0) },
			errSubstr: "Spanner minimum refresh interval must be positive",
		},
		{
			name: "MinimumRefreshIntervalExceedsExpiration",
			mutate: func(c *pb.SpannerBlobAccessConfiguration) {
				c.MinimumRefreshInterval = durationpb.New(15 * 24 * time.Hour)
			},
			errSubstr: "cannot exceed expiration time",
		},
		{
			name:      "ZeroMaximumConcurrentRefreshes",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.MaximumConcurrentRefreshes = 0 },
			errSubstr: "Spanner maximum concurrent refreshes must be positive",
		},
		{
			name:      "ZeroMaximumFindMissingBatchSize",
			mutate:    func(c *pb.SpannerBlobAccessConfiguration) { c.MaximumFindMissingBatchSize = 0 },
			errSubstr: "Spanner maximum FindMissing batch size must be positive",
		},
		{
			name: "ChunkingParametersOnACRejected",
			mutate: func(c *pb.SpannerBlobAccessConfiguration) {
				c.ChunkingParameters = &remoteexecution.RepMaxCdcParams{
					MinChunkSizeBytes: 1024 * 1024,
					HorizonSizeBytes:  64 * 1024,
				}
			},
			useAC:     true,
			errSubstr: "Chunking parameters are only supported for Chunk Storage",
		},
		{
			name: "ChunkingMinChunkSizeTooSmall",
			mutate: func(c *pb.SpannerBlobAccessConfiguration) {
				c.ChunkingParameters = &remoteexecution.RepMaxCdcParams{
					MinChunkSizeBytes: 63,
					HorizonSizeBytes:  64,
				}
			},
			errSubstr: "minimum chunk size of at least 64 bytes",
		},
		{
			name: "ChunkingMinChunkSizeExceedsSpannerLimit",
			mutate: func(c *pb.SpannerBlobAccessConfiguration) {
				c.ChunkingParameters = &remoteexecution.RepMaxCdcParams{
					MinChunkSizeBytes: (spanner.MaximumBlobSizeBytes+1)/2 + 1,
					HorizonSizeBytes:  64 * 1024,
				}
			},
			errSubstr: "exceeds maximum of",
		},
		{
			name: "ChunkingHorizonSizeTooLarge",
			mutate: func(c *pb.SpannerBlobAccessConfiguration) {
				c.ChunkingParameters = &remoteexecution.RepMaxCdcParams{
					MinChunkSizeBytes: 1024 * 1024,
					HorizonSizeBytes:  capabilities.LargestAcceptableHorizonSizeBytes + 1,
				}
			},
			errSubstr: "Horizon size of",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validSpannerConfig()
			tc.mutate(cfg)
			blobAccessCfg := &pb.BlobAccessConfiguration{
				Backend: &pb.BlobAccessConfiguration_Spanner{
					Spanner: cfg,
				},
			}

			require.NoError(t, program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
				var err error
				if tc.useAC {
					_, err = NewBlobAccessFromConfiguration(dependenciesGroup, blobAccessCfg, acCreator)
				} else {
					_, err = NewBlobAccessFromConfiguration(dependenciesGroup, blobAccessCfg, csCreator)
				}
				require.Error(t, err)
				require.Equal(t, codes.InvalidArgument, status.Code(err))
				require.Contains(t, err.Error(), tc.errSubstr)
				return nil
			}))
		})
	}

	t.Run("NilSpannerMessage", func(t *testing.T) {
		blobAccessCfg := &pb.BlobAccessConfiguration{
			Backend: &pb.BlobAccessConfiguration_Spanner{
				Spanner: nil,
			},
		}
		require.NoError(t, program.RunLocal(context.Background(), func(ctx context.Context, siblingsGroup, dependenciesGroup program.Group) error {
			_, err := NewBlobAccessFromConfiguration(dependenciesGroup, blobAccessCfg, csCreator)
			testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Spanner configuration not specified"), err)
			return nil
		}))
	})

	t.Run("ValidCSWithChunkingParametersMergesCapabilities", func(t *testing.T) {
		cfg := validSpannerConfig()
		cfg.ChunkingParameters = &remoteexecution.RepMaxCdcParams{
			MinChunkSizeBytes: (spanner.MaximumBlobSizeBytes + 1) / 2,
			HorizonSizeBytes:  64 * 1024,
		}

		validated, err := validateSpannerBlobAccessConfiguration(cfg, "cs", csCreator.GetDefaultCapabilitiesProvider())
		require.NoError(t, err)
		require.Equal(t, 14*24*time.Hour, validated.expirationTime)
		require.Equal(t, 7*24*time.Hour, validated.minimumRefreshInterval)
		require.Equal(t, int64(16), validated.maximumConcurrentRefreshes)
		require.Equal(t, 1000, validated.maximumFindMissingBatchSize)

		caps, err := validated.capabilitiesProvider.GetCapabilities(context.Background(), digest.EmptyInstanceName)
		require.NoError(t, err)
		require.True(t, caps.CacheCapabilities.SplitBlobSupport)
		require.True(t, caps.CacheCapabilities.SpliceBlobSupport)
		require.Equal(t, cfg.ChunkingParameters, caps.CacheCapabilities.RepMaxCdcParams)
	})

	t.Run("ValidACWithoutChunkingParameters", func(t *testing.T) {
		cfg := validSpannerConfig()
		cfg.TableName = "AC_Blobs"
		cfg.MinimumRefreshInterval = cfg.ExpirationTime

		validated, err := validateSpannerBlobAccessConfiguration(cfg, "ac", acCreator.GetDefaultCapabilitiesProvider())
		require.NoError(t, err)

		caps, err := validated.capabilitiesProvider.GetCapabilities(context.Background(), digest.EmptyInstanceName)
		require.NoError(t, err)
		require.False(t, caps.CacheCapabilities.SplitBlobSupport)
		require.True(t, caps.CacheCapabilities.ActionCacheUpdateCapabilities.UpdateEnabled)
	})
}
