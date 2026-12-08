package path_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"
)

func TestRelativePath(t *testing.T) {
	t.Run("Strings", func(t *testing.T) {
		for _, testCase := range []struct {
			up      int
			down    path.ForwardPath
			unix    string
			windows string
		}{
			{0, nil, ".", "."},
			{1, nil, "..", ".."},
			{3, nil, "../../..", "..\\..\\.."},
			{0, newTestForwardPath("a", "b"), "a/b", "a\\b"},
			{2, newTestForwardPath("a", "b"), "../../a/b", "..\\..\\a\\b"},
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

	t.Run("InvalidWindowsFilename", func(t *testing.T) {
		_, err := path.NewRelativePath(1, newTestForwardPath("a:b")).GetWindowsString(path.WindowsPathFormatStandard)
		require.Error(t, err)
	})

	t.Run("Resolve", func(t *testing.T) {
		// Resolving a RelativePath relative to a directory
		// should yield the same result as resolving its string
		// representation.
		for _, p := range []path.RelativePath{
			path.NewRelativePath(0, nil),
			path.NewRelativePath(2, nil),
			path.NewRelativePath(0, newTestForwardPath("a")),
			path.NewRelativePath(1, newTestForwardPath("a", "b")),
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
}
