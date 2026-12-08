package path_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"
)

func newTestForwardPath(components ...string) path.ForwardPath {
	p := path.ForwardPath{}
	for _, component := range components {
		p = append(p, path.MustNewComponent(component))
	}
	return p
}

func TestForwardPath(t *testing.T) {
	t.Run("Strings", func(t *testing.T) {
		for _, testCase := range []struct {
			path    path.ForwardPath
			unix    string
			windows string
		}{
			{nil, ".", "."},
			{newTestForwardPath("a"), "a", "a"},
			{newTestForwardPath("a", "b", "c"), "a/b/c", "a\\b\\c"},
		} {
			require.Equal(t, testCase.unix, testCase.path.GetUNIXString())
			windows, err := testCase.path.GetWindowsString(path.WindowsPathFormatStandard)
			require.NoError(t, err)
			require.Equal(t, testCase.windows, windows)
		}
	})

	t.Run("InvalidWindowsFilename", func(t *testing.T) {
		_, err := newTestForwardPath("a", "b?").GetWindowsString(path.WindowsPathFormatStandard)
		require.Error(t, err)
	})

	t.Run("Resolve", func(t *testing.T) {
		builder, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(newTestForwardPath("a", "b"), scopeWalker))
		require.Equal(t, "a/b", builder.GetUNIXString())
	})

	t.Run("RelativeToReversible", func(t *testing.T) {
		for _, testCase := range []struct {
			target   path.ForwardPath
			base     path.ForwardPath
			expected string
		}{
			{nil, nil, "."},
			{newTestForwardPath("a", "b"), newTestForwardPath("a", "b"), "."},
			{newTestForwardPath("a", "b", "c"), nil, "a/b/c"},
			{nil, newTestForwardPath("a", "b"), "../.."},
			{newTestForwardPath("a", "b", "c"), newTestForwardPath("a"), "b/c"},
			{newTestForwardPath("a"), newTestForwardPath("a", "b", "c"), "../.."},
			{newTestForwardPath("a", "x", "y"), newTestForwardPath("a", "b", "c"), "../../x/y"},
			{newTestForwardPath("external", "b", "file"), newTestForwardPath("external", "a", "dir"), "../../b/file"},
		} {
			p := testCase.target.RelativeToReversible(testCase.base)
			require.Equal(t, testCase.expected, p.GetUNIXString())

			// Applying the relative path to the base
			// lexically should yield the target again.
			components := append(path.ForwardPath{}, testCase.base[:len(testCase.base)-p.GetUp()]...)
			components = append(components, p.GetDown()...)
			require.Equal(t, append(path.ForwardPath{}, testCase.target...), components)
		}
	})

	t.Run("RelativeToDoesNotAlias", func(t *testing.T) {
		// Appending to the resulting path should not modify the
		// original path, even if it has spare capacity.
		target := make(path.ForwardPath, 0, 10)
		target = append(target, path.MustNewComponent("a"), path.MustNewComponent("b"))
		down := append(target.RelativeToReversible(newTestForwardPath("a")).GetDown(), path.MustNewComponent("c"))
		require.Equal(t, newTestForwardPath("b", "c"), down)
		require.Equal(t, newTestForwardPath("a", "b"), target)
		require.Equal(t, path.MustNewComponent("b"), target[:3][1])
		require.NotEqual(t, path.MustNewComponent("c"), target[:3][2])
	})
}
