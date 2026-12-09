package path_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestRelativePath(t *testing.T) {
	t.Run("Strings", func(t *testing.T) {
		for _, testCase := range []struct {
			up      int
			down    path.ForwardPath
			unix    string
			windows string
		}{
			{0, path.ForwardPath{}, ".", "."},
			{1, path.ForwardPath{}, "..", ".."},
			{3, path.ForwardPath{}, "../../..", "..\\..\\.."},
			{0, newTestForwardPath("a", "b"), "a/b", "a\\b"},
			{2, newTestForwardPath("a", "b"), "../../a/b", "..\\..\\a\\b"},
			{0, mustParseForwardPath("a/b/"), "a/b/", "a\\b\\"},
			{2, mustParseForwardPath("a/"), "../../a/", "..\\..\\a\\"},
		} {
			p := path.NewRelativePath(testCase.up, testCase.down)
			require.Equal(t, testCase.up, p.GetUp())
			require.Equal(t, testCase.down, p.GetDown())
			require.Equal(t, testCase.unix, p.GetUNIXString())
			windows, err := p.GetWindowsString(path.WindowsPathFormatStandard)
			require.NoError(t, err)
			require.Equal(t, testCase.windows, windows)
		}
	})

	t.Run("StripTrailingSlash", func(t *testing.T) {
		p := path.NewRelativePath(2, mustParseForwardPath("a/"))
		require.Equal(t, "../../a", p.StripTrailingSlash().GetUNIXString())
		require.Equal(t, "../../a/", p.GetUNIXString())
		require.Equal(t, path.NewRelativePath(2, path.ForwardPath{}), path.NewRelativePath(2, path.ForwardPath{}).StripTrailingSlash())
	})

	t.Run("InvalidWindowsFilename", func(t *testing.T) {
		_, err := path.NewRelativePath(1, newTestForwardPath("a:b")).GetWindowsString(path.WindowsPathFormatStandard)
		require.Error(t, err)
	})

	t.Run("Resolve", func(t *testing.T) {
		// Resolving a RelativePath relative to a directory
		// should yield the same result as resolving its string
		// representation.
		for _, p := range []path.RelativePath{
			path.NewRelativePath(0, path.ForwardPath{}),
			path.NewRelativePath(2, path.ForwardPath{}),
			path.NewRelativePath(0, newTestForwardPath("a")),
			path.NewRelativePath(1, newTestForwardPath("a", "b")),
			path.NewRelativePath(0, mustParseForwardPath("a/")),
			path.NewRelativePath(1, mustParseForwardPath("a/b/")),
		} {
			expected, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
			require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("/x/y/z/"+p.GetUNIXString()), scopeWalker))

			base, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
			require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("/x/y/z/"), scopeWalker))
			actual, scopeWalker := base.Join(path.VoidScopeWalker)
			require.NoError(t, path.Resolve(p, scopeWalker))

			require.Equal(t, expected.GetUNIXString(), actual.GetUNIXString(), p.GetUNIXString())
		}
	})

	t.Run("ResolveTrailingSlash", func(t *testing.T) {
		// A trailing slash should require that the final
		// component is a directory.
		ctrl := gomock.NewController(t)
		dirX := mock.NewMockComponentWalker(ctrl)
		dirA := mock.NewMockComponentWalker(ctrl)
		dirX.EXPECT().OnDirectory(path.MustNewComponent("a")).
			Return(path.GotDirectory{Child: dirA, IsReversible: true}, nil)
		require.NoError(t, path.Resolve(
			path.NewRelativePath(0, mustParseForwardPath("a/")),
			path.NewRelativeScopeWalker(dirX),
		))

		dirX.EXPECT().OnTerminal(path.MustNewComponent("a"))
		require.NoError(t, path.Resolve(
			path.NewRelativePath(0, newTestForwardPath("a")),
			path.NewRelativeScopeWalker(dirX),
		))
	})

	t.Run("ResolveTerminalSymlink", func(t *testing.T) {
		// If the final component is a symbolic link, resolution
		// should continue at its target.
		ctrl := gomock.NewController(t)
		dirX := mock.NewMockComponentWalker(ctrl)
		dirX.EXPECT().OnUp().Return(dirX, nil)
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		dirX.EXPECT().OnTerminal(path.MustNewComponent("a")).Return(&path.GotSymlink{
			Parent: scopeWalker,
			Target: path.UNIXFormat.NewParser("b"),
		}, nil)
		dirY := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnRelative().Return(dirY, nil)
		dirY.EXPECT().OnTerminal(path.MustNewComponent("b"))
		require.NoError(t, path.Resolve(
			path.NewRelativePath(1, newTestForwardPath("a")),
			path.NewRelativeScopeWalker(dirX),
		))
	})
}
