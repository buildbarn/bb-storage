package path_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

func TestForceRelativeParser(t *testing.T) {
	ctrl := gomock.NewController(t)

	t.Run("Scopes", func(t *testing.T) {
		// Regardless of the scope of the path, the ScopeWalker
		// should only see OnRelative().
		for _, p := range []path.Parser{
			path.UNIXFormat.NewParser("hello"),
			path.UNIXFormat.NewParser("/hello"),
			path.WindowsFormat.NewParser("C:\\hello"),
			path.WindowsFormat.NewParser("\\\\server\\share\\hello"),
		} {
			scopeWalker := mock.NewMockScopeWalker(ctrl)
			componentWalker := mock.NewMockComponentWalker(ctrl)
			scopeWalker.EXPECT().OnRelative().Return(componentWalker, nil)
			componentWalker.EXPECT().OnTerminal(path.MustNewComponent("hello"))

			require.NoError(t, path.Resolve(path.NewForceRelativeParser(p), scopeWalker))
		}
	})

	t.Run("BuilderGrafting", func(t *testing.T) {
		// Combined with Builder, it can be used to place an
		// absolute path underneath another directory.
		b, scopeWalker := path.RootBuilder.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("/mnt/host"), scopeWalker))
		b, scopeWalker = b.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.NewForceRelativeParser(path.UNIXFormat.NewParser("/usr/lib/../bin/")), scopeWalker))
		require.Equal(t, "/mnt/host/usr/lib/../bin/", b.GetUNIXString())
	})
}
