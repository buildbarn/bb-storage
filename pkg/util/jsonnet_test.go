package util_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/proto/configuration/tls"
	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestUnmarshalConfigurationFromFile(t *testing.T) {
	t.Run("RelativeImport", func(t *testing.T) {
		// Imports should be resolved relative to the directory
		// containing the configuration file, as opposed to the
		// working directory of the process.
		directory := t.TempDir()
		require.NoError(t, os.WriteFile(
			filepath.Join(directory, "common.libsonnet"),
			[]byte(`{ serverName: 'example.com' }`),
			0o644))
		configurationPath := filepath.Join(directory, "config.jsonnet")
		require.NoError(t, os.WriteFile(
			configurationPath,
			[]byte(`local common = import 'common.libsonnet'; { serverName: common.serverName }`),
			0o644))

		var configuration tls.ClientConfiguration
		require.NoError(t, util.UnmarshalConfigurationFromFile(configurationPath, &configuration))
		require.Equal(t, "example.com", configuration.ServerName)
	})

	t.Run("NonexistentFile", func(t *testing.T) {
		configurationPath := filepath.Join(t.TempDir(), "nonexistent.jsonnet")
		var configuration tls.ClientConfiguration
		require.ErrorContains(
			t,
			util.UnmarshalConfigurationFromFile(configurationPath, &configuration),
			configurationPath)
	})
}
