package path_test

import (
	"strings"
	"testing"

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestForwardPath(components ...string) path.ForwardPath {
	l := make([]path.Component, 0, len(components))
	for _, component := range components {
		l = append(l, path.MustNewComponent(component))
	}
	return path.NewForwardPath(l...)
}

func mustParseForwardPath(s string) path.ForwardPath {
	p, componentWalker := path.ForwardPath{}.Join(path.VoidComponentWalker)
	if err := path.Resolve(path.UNIXFormat.NewParser(s), path.NewRelativeScopeWalker(componentWalker)); err != nil {
		panic(err)
	}
	return *p
}

func TestForwardPath(t *testing.T) {
	t.Run("Strings", func(t *testing.T) {
		for _, testCase := range []struct {
			path    path.ForwardPath
			unix    string
			windows string
		}{
			{path.ForwardPath{}, ".", "."},
			{newTestForwardPath("a"), "a", "a"},
			{newTestForwardPath("a", "b", "c"), "a/b/c", "a\\b\\c"},
			{mustParseForwardPath("a/"), "a/", "a\\"},
			{mustParseForwardPath("a/b/c/"), "a/b/c/", "a\\b\\c\\"},
		} {
			require.Equal(t, testCase.unix, testCase.path.GetUNIXString())
			windows, err := testCase.path.GetWindowsString(path.WindowsPathFormatStandard)
			require.NoError(t, err)
			require.Equal(t, testCase.windows, windows)
		}
	})

	t.Run("TrailingSlash", func(t *testing.T) {
		// Paths that don't contain any filenames always refer
		// to a directory. They should never have a trailing
		// slash, so that there is only a single representation.
		require.Equal(t, path.ForwardPath{}, mustParseForwardPath("./"))

		// Appending a component should remove the trailing
		// slash. The original path should be left intact.
		p := mustParseForwardPath("a/")
		require.Equal(t, newTestForwardPath("a", "b"), p.Append(path.MustNewComponent("b")))
		require.Equal(t, "a/", p.GetUNIXString())

		// Trailing slashes can be stripped. The original path
		// should be left intact.
		require.Equal(t, newTestForwardPath("a"), p.StripTrailingSlash())
		require.Equal(t, "a/", p.GetUNIXString())
		require.Equal(t, newTestForwardPath("a"), newTestForwardPath("a").StripTrailingSlash())
		require.Equal(t, path.ForwardPath{}, path.ForwardPath{}.StripTrailingSlash())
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
			base     path.ComponentPath
			expected string
		}{
			{path.ForwardPath{}, nil, "."},
			{newTestForwardPath("a", "b"), newTestComponentPath("a", "b"), "."},
			{mustParseForwardPath("a/b/"), newTestComponentPath("a", "b"), "."},
			{newTestForwardPath("a", "b", "c"), nil, "a/b/c"},
			{path.ForwardPath{}, newTestComponentPath("a", "b"), "../.."},
			{mustParseForwardPath("a/b/c/"), newTestComponentPath("a"), "b/c/"},
			{newTestForwardPath("a", "b", "c"), newTestComponentPath("a"), "b/c"},
			{newTestForwardPath("a"), newTestComponentPath("a", "b", "c"), "../.."},
			{newTestForwardPath("a", "x", "y"), newTestComponentPath("a", "b", "c"), "../../x/y"},
			{newTestForwardPath("external", "b", "file"), newTestComponentPath("external", "a", "dir"), "../../b/file"},
		} {
			p := testCase.target.RelativeToReversible(testCase.base)
			require.Equal(t, testCase.expected, p.GetUNIXString())

			// Applying the relative path to the base
			// lexically should yield the target again.
			// Trailing slashes are only preserved if the
			// resulting path contains any filenames.
			require.Equal(
				t,
				testCase.target.ToComponentPath(),
				append(
					append(path.ComponentPath(nil), testCase.base[:len(testCase.base)-p.GetUp()]...),
					p.GetDown().ToComponentPath()...,
				),
			)
			require.Equal(
				t,
				strings.HasSuffix(testCase.target.GetUNIXString(), "/") && len(p.GetDown().ToComponentPath()) > 0,
				strings.HasSuffix(p.GetDown().GetUNIXString(), "/"),
			)
		}
	})

	t.Run("DoesNotAlias", func(t *testing.T) {
		// Appending to lists returned by ToComponentPath() should not
		// modify the original path, even if the underlying
		// storage has spare capacity.
		p := newTestForwardPath("a", "b", "c").Append(path.MustNewComponent("d"))
		l1 := append(p.ToComponentPath(), path.MustNewComponent("x"))
		l2 := append(p.RelativeToReversible(newTestComponentPath("a")).GetDown().ToComponentPath(), path.MustNewComponent("y"))
		p.Append(path.MustNewComponent("z"))
		require.Equal(t, newTestComponentPath("a", "b", "c", "d", "x"), l1)
		require.Equal(t, newTestComponentPath("b", "c", "d", "y"), l2)
		require.Equal(t, newTestForwardPath("a", "b", "c", "d"), p)
	})
}

func TestForwardPathJoin(t *testing.T) {
	ctrl := gomock.NewController(t)

	parse := func(start path.ForwardPath, s string) (path.ForwardPath, error) {
		p, componentWalker := start.Join(path.VoidComponentWalker)
		err := path.Resolve(path.UNIXFormat.NewParser(s), path.NewRelativeScopeWalker(componentWalker))
		return *p, err
	}

	t.Run("Parse", func(t *testing.T) {
		// When used in combination with VoidComponentWalker,
		// strings can be converted to ForwardPaths.
		for input, expected := range map[string]path.ForwardPath{
			".":       {},
			"./":      {},
			"a":       newTestForwardPath("a"),
			"a/b/c":   newTestForwardPath("a", "b", "c"),
			"a/b/c/":  mustParseForwardPath("a/b/c/"),
			"./a//b/": mustParseForwardPath("a/b/"),
			"a/b/.":   mustParseForwardPath("a/b/"),
		} {
			p, err := parse(path.ForwardPath{}, input)
			require.NoError(t, err, input)
			require.Equal(t, expected, p, input)
		}
	})

	t.Run("NonCanonical", func(t *testing.T) {
		// Whether a string is in canonical form can be
		// determined by converting it back to a string.
		for input, isCanonical := range map[string]bool{
			".":     true,
			"a/b":   true,
			"a/b/":  true,
			"a/b//": false,
			"./a":   false,
			"a//b":  false,
			"a/./b": false,
		} {
			p, err := parse(path.ForwardPath{}, input)
			require.NoError(t, err, input)
			require.Equal(t, isCanonical, p.GetUNIXString() == input, input)
		}
	})

	t.Run("DotDot", func(t *testing.T) {
		// VoidComponentWalker does not report directories as
		// being reversible, meaning ".." components can't be
		// removed.
		_, err := parse(path.ForwardPath{}, "a/../b")
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Path contains a \"..\" component following \"a\", which may be a symbolic link"), err)

		_, err = parse(path.ForwardPath{}, "../a")
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Path resolves to a location above the root of the forward path"), err)
	})

	t.Run("NonEmptyStart", func(t *testing.T) {
		// Resolution should start at the location of the
		// original path. Components of the original path may
		// be removed. The original path should remain intact.
		start := newTestForwardPath("a", "b")
		p, err := parse(start, "c/d")
		require.NoError(t, err)
		require.Equal(t, newTestForwardPath("a", "b", "c", "d"), p)

		p, err = parse(start, "../c")
		require.NoError(t, err)
		require.Equal(t, newTestForwardPath("a", "c"), p)

		p, err = parse(start, "..")
		require.NoError(t, err)
		require.Equal(t, mustParseForwardPath("a/"), p)

		p, err = parse(start, "../..")
		require.NoError(t, err)
		require.Equal(t, path.ForwardPath{}, p)

		p, err = parse(start, ".")
		require.NoError(t, err)
		require.Equal(t, mustParseForwardPath("a/b/"), p)

		p, err = parse(mustParseForwardPath("a/b/"), "c")
		require.NoError(t, err)
		require.Equal(t, newTestForwardPath("a", "b", "c"), p)

		require.Equal(t, newTestForwardPath("a", "b"), start)
	})

	t.Run("Absolute", func(t *testing.T) {
		p, componentWalker := path.ForwardPath{}.Join(path.VoidComponentWalker)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("/usr/lib/jvm"), path.NewAbsoluteScopeWalker(componentWalker)))
		require.Equal(t, newTestForwardPath("usr", "lib", "jvm"), *p)
	})

	t.Run("RelativeSymlink", func(t *testing.T) {
		// The names of symbolic links should not be recorded.
		// Their targets should be resolved relative to the
		// directory containing them.
		root := mock.NewMockComponentWalker(ctrl)
		dirA := mock.NewMockComponentWalker(ctrl)
		symlinkParent := mock.NewMockScopeWalker(ctrl)
		dirB := mock.NewMockComponentWalker(ctrl)
		root.EXPECT().OnDirectory(path.MustNewComponent("a")).
			Return(path.GotDirectory{Child: dirA, IsReversible: true}, nil)
		dirA.EXPECT().OnDirectory(path.MustNewComponent("link")).
			Return(path.GotSymlink{Parent: symlinkParent, Target: path.UNIXFormat.NewParser("../b")}, nil)
		symlinkParent.EXPECT().OnRelative().Return(dirA, nil)
		dirA.EXPECT().OnUp().Return(root, nil)
		root.EXPECT().OnDirectory(path.MustNewComponent("b")).
			Return(path.GotDirectory{Child: dirB, IsReversible: true}, nil)
		dirB.EXPECT().OnTerminal(path.MustNewComponent("file"))

		p, componentWalker := path.ForwardPath{}.Join(root)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("a/link/file"), path.NewRelativeScopeWalker(componentWalker)))
		require.Equal(t, newTestForwardPath("b", "file"), *p)
	})

	t.Run("AbsoluteSymlink", func(t *testing.T) {
		// Absolute symbolic link targets should cause the
		// recorded path to be cleared.
		dirX := mock.NewMockComponentWalker(ctrl)
		symlinkParent := mock.NewMockScopeWalker(ctrl)
		root := mock.NewMockComponentWalker(ctrl)
		dirC := mock.NewMockComponentWalker(ctrl)
		dirX.EXPECT().OnDirectory(path.MustNewComponent("link")).
			Return(path.GotSymlink{Parent: symlinkParent, Target: path.UNIXFormat.NewParser("/c")}, nil)
		symlinkParent.EXPECT().OnAbsolute().Return(root, nil)
		root.EXPECT().OnDirectory(path.MustNewComponent("c")).
			Return(path.GotDirectory{Child: dirC, IsReversible: true}, nil)
		dirC.EXPECT().OnTerminal(path.MustNewComponent("file"))

		p, componentWalker := newTestForwardPath("x").Join(dirX)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("link/file"), path.NewRelativeScopeWalker(componentWalker)))
		require.Equal(t, newTestForwardPath("c", "file"), *p)
	})

	t.Run("TerminalSymlink", func(t *testing.T) {
		// Symbolic links in the final component should also be
		// followed.
		dirA := mock.NewMockComponentWalker(ctrl)
		symlinkParent := mock.NewMockScopeWalker(ctrl)
		dirA.EXPECT().OnTerminal(path.MustNewComponent("link")).
			Return(&path.GotSymlink{Parent: symlinkParent, Target: path.UNIXFormat.NewParser("target")}, nil)
		symlinkParent.EXPECT().OnRelative().Return(dirA, nil)
		dirA.EXPECT().OnTerminal(path.MustNewComponent("target"))

		p, componentWalker := newTestForwardPath("a").Join(dirA)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("link"), path.NewRelativeScopeWalker(componentWalker)))
		require.Equal(t, newTestForwardPath("a", "target"), *p)
	})

	t.Run("DriveLetterSymlink", func(t *testing.T) {
		// Drive letters cannot be represented.
		dirA := mock.NewMockComponentWalker(ctrl)
		dirA.EXPECT().OnTerminal(path.MustNewComponent("link")).
			Return(&path.GotSymlink{Parent: mock.NewMockScopeWalker(ctrl), Target: path.WindowsFormat.NewParser("C:\\x")}, nil)

		_, componentWalker := path.ForwardPath{}.Join(dirA)
		err := path.Resolve(path.UNIXFormat.NewParser("link"), path.NewRelativeScopeWalker(componentWalker))
		testutil.RequireEqualStatus(t, status.Error(codes.InvalidArgument, "Path has a drive letter, which cannot be represented as a forward path"), err)
	})
}
