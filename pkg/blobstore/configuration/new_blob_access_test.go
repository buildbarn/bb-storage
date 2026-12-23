package configuration_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/configuration"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/program"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/blobstore"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLocalChunkStorageCapabilities(t *testing.T) {
	// Use the same local store as a read cache and as a standalone
	// backend. Only the latter needs to supply chunking parameters.
	const config = `
local store = {
  keyLocationMap: { inMemory: { entries: 1024 }, maximumGetAttempts: 16, maximumPutAttempts: 64 },
  oldBlocks: 1, currentBlocks: 1, newBlocks: 1,
  blocksInMemory: { blockSizeBytes: 1024 * 1024 },
};
{
  withLabels: {
    labels: { cache: { 'local': store } },
    backend: { demultiplexing: { instanceNamePrefixes: {
      standalone: { backend: { label: 'cache' } },
      cached: { backend: { readCaching: {
        fast: { label: 'cache' },
        slow: { 'local': store { chunkingParameters: { minChunkSizeBytes: 65536, horizonSizeBytes: 524288 } } },
        replicator: { 'local': {} },
      } } },
    } } },
  },
}`
	path := filepath.Join(t.TempDir(), "cs.jsonnet")
	require.NoError(t, os.WriteFile(path, []byte(config), 0o600))
	var cs pb.BlobAccessConfiguration
	require.NoError(t, util.UnmarshalConfigurationFromFile(path, &cs))
	require.NoError(t, program.RunLocal(t.Context(), func(ctx context.Context, _, dependencies program.Group) error {
		info, err := configuration.NewBlobAccessFromConfiguration(dependencies, &cs, configuration.NewCSBlobAccessCreator(nil, 1<<20))
		if err != nil {
			return err
		}

		_, err = info.BlobAccess.GetCapabilities(ctx, util.Must(digest.NewInstanceName("standalone")))
		require.Equal(t, codes.Internal, status.Code(err))
		require.ErrorContains(t, err, "RepMaxCDC")

		caps, err := info.BlobAccess.GetCapabilities(ctx, util.Must(digest.NewInstanceName("cached")))
		require.NoError(t, err)
		require.EqualValues(t, 65536, caps.GetCacheCapabilities().GetRepMaxCdcParams().GetMinChunkSizeBytes())
		return nil
	}))
}
