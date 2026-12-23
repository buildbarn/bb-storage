package path_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestComponentPath(components ...string) path.ComponentPath {
	var p path.ComponentPath
	for _, component := range components {
		p = append(p, path.MustNewComponent(component))
	}
	return p
}

func TestComponentPath(t *testing.T) {
	t.Run("Strings", func(t *testing.T) {
		for _, testCase := range []struct {
			path    path.ComponentPath
			unix    string
			windows string
		}{
			{nil, ".", "."},
			{path.ComponentPath{}, ".", "."},
			{newTestComponentPath("a"), "a", "a"},
			{newTestComponentPath("a", "b", "c"), "a/b/c", "a\\b\\c"},
		} {
			require.Equal(t, testCase.unix, testCase.path.GetUNIXString())
			require.Equal(t, testCase.windows, mustGetWindowsString(testCase.path))
		}
	})

	t.Run("InvalidWindowsFilename", func(t *testing.T) {
		_, err := newTestComponentPath("a", "b?").GetWindowsString(path.WindowsPathFormatStandard)
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Invalid pathname component \"b?\": Pathname component contains reserved characters"), err)
	})

	t.Run("ToForwardPath", func(t *testing.T) {
		require.Equal(t, path.ForwardPath{}, path.ComponentPath(nil).ToForwardPath())
		require.Equal(t, path.ForwardPath{}, path.ComponentPath{}.ToForwardPath())
		require.Equal(t, newTestForwardPath("a", "b"), newTestComponentPath("a", "b").ToForwardPath())

		// Appending to the resulting path should not overwrite
		// the components that follow the prefix, even though
		// the underlying storage has spare capacity.
		p := newTestComponentPath("a", "b", "c")
		require.Equal(t, newTestForwardPath("a", "x"), p[:1].ToForwardPath().Append(path.MustNewComponent("x")))
		require.Equal(t, newTestComponentPath("a", "x"), append(p[:1].ToForwardPath().ToComponentPath(), path.MustNewComponent("x")))
		require.Equal(t, newTestComponentPath("a", "b", "c"), p)
	})

	t.Run("RelativeToReversible", func(t *testing.T) {
		for _, testCase := range []struct {
			target   path.ComponentPath
			base     path.ComponentPath
			expected string
		}{
			{nil, nil, "."},
			{newTestComponentPath("a", "b"), newTestComponentPath("a", "b"), "."},
			{newTestComponentPath("a", "b", "c"), nil, "a/b/c"},
			{nil, newTestComponentPath("a", "b"), "../.."},
			{newTestComponentPath("a", "b", "c"), newTestComponentPath("a"), "b/c"},
			{newTestComponentPath("a"), newTestComponentPath("a", "b", "c"), "../.."},
			{newTestComponentPath("a", "x", "y"), newTestComponentPath("a", "b", "c"), "../../x/y"},
		} {
			require.Equal(t, testCase.expected, testCase.target.RelativeToReversible(testCase.base).GetUNIXString())
		}
	})

	t.Run("Resolve", func(t *testing.T) {
		for _, p := range []path.ComponentPath{
			nil,
			newTestComponentPath("a"),
			newTestComponentPath("a", "b"),
		} {
			// The final component should be resolved as if
			// no trailing slash is present.
			parsed, componentWalker := path.ForwardPath{}.Join(path.VoidComponentWalker)
			require.NoError(t, path.Resolve(p, path.NewRelativeScopeWalker(componentWalker)))
			require.Equal(t, p.ToForwardPath(), *parsed)
		}
	})
}
