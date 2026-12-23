package path_test

import (
	"testing"

	"github.com/buildbarn/bb-storage/internal/mock"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
)

func mustGetWindowsString(p path.Stringer) string {
	s, err := p.GetWindowsString(path.WindowsPathFormatStandard)
	if err != nil {
		panic(err)
	}
	return s
}

func mustGetWindowsDevicePathString(p path.Stringer) string {
	s, err := p.GetWindowsString(path.WindowsPathFormatDevicePath)
	if err != nil {
		panic(err)
	}
	return s
}

func TestBuilder(t *testing.T) {
	ctrl := gomock.NewController(t)

	// The following paths should remain completely identical when
	// resolved without making any assumptions about the layout of
	// the underlying file system. ".." elements should not be
	// removed from paths.
	t.Run("UNIXIdentity", func(t *testing.T) {
		for _, p := range []string{
			".",
			"..",
			"/",
			"hello",
			"hello/",
			"hello/..",
			"/hello/",
			"/hello/..",
			"/hello/../world",
			"/hello/../world/",
			"/hello/../world/foo",
		} {
			t.Run(p, func(t *testing.T) {
				builder1, scopewalker1 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(path.UNIXFormat.NewParser(p), scopewalker1))
				require.Equal(t, p, builder1.GetUNIXString())

				builder2, scopewalker2 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(builder1, scopewalker2))
				require.Equal(t, p, builder2.GetUNIXString())
			})
		}
	})

	t.Run("WindowsParseUNIXPaths", func(t *testing.T) {
		for _, data := range [][]string{
			{".", "."},
			{"..", ".."},
			{"/", "\\."},
			{"hello", "hello"},
			{"hello/", "hello\\."},
			{"hello/..", "hello\\.."},
			{"/hello/", "\\hello\\."},
			{"/hello/..", "\\hello\\.."},
			{"/hello/../world", "\\hello\\..\\world"},
			{"/hello/../world/", "\\hello\\..\\world\\."},
			{"/hello/../world/foo", "\\hello\\..\\world\\foo"},
		} {
			p := data[0]
			expected := data[1]
			t.Run(p, func(t *testing.T) {
				// Windows Parser, compare Windows and UNIX string identity.
				builder1, scopewalker1 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(p), scopewalker1))
				require.Equal(t, expected, mustGetWindowsString(builder1))
				require.Equal(t, p, builder1.GetUNIXString())

				builder2, scopewalker2 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(builder1, scopewalker2))
				require.Equal(t, expected, mustGetWindowsString(builder2))
				require.Equal(t, p, builder2.GetUNIXString())
			})
		}
	})

	t.Run("WindowsIdentity", func(t *testing.T) {
		for _, p := range []string{
			"C:\\.",
			"C:\\hello\\.",
			"C:\\hello\\..",
			"C:\\hello\\..\\world",
			"C:\\hello\\..\\world\\.",
			"C:\\hello\\..\\world\\foo",
			"C:\\hello\\..\\world\\foo",
			"\\\\server\\share\\hello\\.",
			"\\\\server\\share\\hello\\..\\world",
			"\\\\server\\share\\hello\\..\\world\\.",
			"\\\\server\\share\\hello\\..\\world\\foo",
		} {
			t.Run(p, func(t *testing.T) {
				builder1, scopewalker1 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(p), scopewalker1))
				require.Equal(t, p, mustGetWindowsString(builder1))

				builder2, scopewalker2 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(builder1, scopewalker2))
				require.Equal(t, p, mustGetWindowsString(builder2))
			})
		}
	})

	t.Run("WindowsParseAndWriteUNIXPaths", func(t *testing.T) {
		for _, data := range [][]string{
			{"C:\\", "/"},
			{"C:\\.", "/"},
			{"C:\\hello\\", "/hello/"},
			{"C:\\hello\\.", "/hello/"},
			{"C:\\hello\\..", "/hello/.."},
			{"C:\\hello\\.\\world", "/hello/world"},
			{"C:\\hello\\..\\world", "/hello/../world"},
			{"C:\\hello\\..\\world\\", "/hello/../world/"},
			{"C:\\hello\\..\\world\\foo", "/hello/../world/foo"},
			{"C:\\hello\\\\..\\world\\foo", "/hello/../world/foo"},
		} {
			p := data[0]
			expected := data[1]
			t.Run(p, func(t *testing.T) {
				builder1, scopewalker1 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(p), scopewalker1))
				require.Equal(t, expected, builder1.GetUNIXString())

				builder2, scopewalker2 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(builder1, scopewalker2))
				require.Equal(t, expected, builder2.GetUNIXString())
			})
		}
	})

	t.Run("WindowsParseCasing", func(t *testing.T) {
		for _, data := range [][]string{
			{"./bar", "bar"},
			{"./bar\\", "bar\\."},
			{"c:", "C:\\."},
			{"c:.", "C:\\."},
			{"c:Hello", "C:\\Hello"},
			{"c:\\", "C:\\."},
			{"c:\\.", "C:\\."},
			{"c:\\Hello\\", "C:\\Hello\\."},
			{"c:\\Hello\\.", "C:\\Hello\\."},
			{"c:\\Hello\\..", "C:\\Hello\\.."},
			{"c:\\Hello\\.\\world", "C:\\Hello\\world"},
			{"c:\\Hello\\..\\world", "C:\\Hello\\..\\world"},
			{"c:\\Hello\\..\\world", "C:\\Hello\\..\\world"},
			{"c:\\Hello\\..\\world\\", "C:\\Hello\\..\\world\\."},
			{"c:\\Hello\\..\\world\\foo", "C:\\Hello\\..\\world\\foo"},
			{"c:\\\\Hello\\\\..\\world\\foo", "C:\\Hello\\..\\world\\foo"},
			{"\\\\Server\\Share\\Hello\\\\..\\world\\foo", "\\\\Server\\Share\\Hello\\..\\world\\foo"},
		} {
			p := data[0]
			expected := data[1]
			t.Run(p, func(t *testing.T) {
				builder1, scopewalker1 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(p), scopewalker1))
				require.Equal(t, expected, mustGetWindowsString(builder1))

				builder2, scopewalker2 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(builder1, scopewalker2))
				require.Equal(t, expected, mustGetWindowsString(builder2))
			})
		}
	})

	// The following paths can be normalized, even when making no
	// assumptions about the layout of the underlying file system.
	t.Run("UNIXNormalized", func(t *testing.T) {
		for from, to := range map[string]string{
			"":            ".",
			"./":          ".",
			"./.":         ".",
			"../":         "..",
			"../.":        "..",
			"//":          "/",
			"/.":          "/",
			"/./":         "/",
			"/..":         "/",
			"/../":        "/",
			"/hello/.":    "/hello/",
			"/hello/../.": "/hello/..",
		} {
			t.Run(from, func(t *testing.T) {
				builder1, scopeWalker1 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(path.UNIXFormat.NewParser(from), scopeWalker1))
				require.Equal(t, to, builder1.GetUNIXString())

				builder2, scopeWalker2 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(builder1, scopeWalker2))
				require.Equal(t, to, builder2.GetUNIXString())
			})
		}
	})

	t.Run("WindowsNormalized", func(t *testing.T) {
		for from, to := range map[string]string{
			"":                                    ".",
			"./":                                  ".",
			"./.":                                 ".",
			"../":                                 "..",
			"../.":                                "..",
			"/.":                                  "\\.",
			"/./":                                 "\\.",
			"/..":                                 "\\.",
			"/../":                                "\\.",
			"/hello/.":                            "\\hello\\.",
			"/hello/../.":                         "\\hello\\..",
			"//Server/Share/hello":                "\\\\Server\\Share\\hello",
			"//Server/Share/.":                    "\\\\Server\\Share\\.",
			"//Server/Share/./":                   "\\\\Server\\Share\\.",
			"//Server/Share/..":                   "\\\\Server\\Share\\.",
			"//Server/Share/../":                  "\\\\Server\\Share\\.",
			"//Server/Share/hello/.":              "\\\\Server\\Share\\hello\\.",
			"//Server/Share/hello/../.":           "\\\\Server\\Share\\hello\\..",
			"/\\Server\\Share/hello/../.":         "\\\\Server\\Share\\hello\\..",
			"\\\\?\\C:\\hello\\.":                 "C:\\hello\\.",
			"\\\\?\\UNC\\Server\\Share\\hello\\.": "\\\\Server\\Share\\hello\\.",
			"\\??\\C:\\hello\\.":                  "C:\\hello\\.",
			"\\??\\Z:\\file0":                     "Z:\\file0",
			"\\??\\UNC\\Server\\Share\\hello\\.":  "\\\\Server\\Share\\hello\\.",
			"\\\\.\\C:\\hello\\.":                 "C:\\hello\\.",
			"\\\\.\\UNC\\Server\\Share\\hello\\.": "\\\\Server\\Share\\hello\\.",
		} {
			t.Run(from, func(t *testing.T) {
				builder1, scopeWalker1 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(from), scopeWalker1))
				require.Equal(t, to, mustGetWindowsString(builder1))

				builder2, scopeWalker2 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(builder1, scopeWalker2))
				require.Equal(t, to, mustGetWindowsString(builder2))
			})
		}
	})

	// Invalid UNC paths should return an error.
	t.Run("WindowsInvalidUNC", func(t *testing.T) {
		for _, p := range []string{
			"//",
			"///",
			"//s//",
		} {
			t.Run(p, func(t *testing.T) {
				_, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.Error(t, path.Resolve(path.WindowsFormat.NewParser(p), scopeWalker))
			})
		}
	})

	// Paths generated by joining with RootBuilder should start the
	// resolution process at the root directory.
	t.Run("Root", func(t *testing.T) {
		for from, to := range map[string]string{
			"":         "/",
			"hello":    "/hello",
			"/hello":   "/hello",
			"..":       "/",
			"../hello": "/hello",
		} {
			t.Run(from, func(t *testing.T) {
				builder1, scopeWalker1 := path.RootBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(path.UNIXFormat.NewParser(from), scopeWalker1))
				require.Equal(t, to, builder1.GetUNIXString())

				builder2, scopeWalker2 := path.EmptyBuilder.Join(path.VoidScopeWalker)
				require.NoError(t, path.Resolve(builder1, scopeWalker2))
				require.Equal(t, to, builder2.GetUNIXString())
			})
		}
	})

	// When OnDirectory() returns a GotDirectory response with
	// IsReversible == true, we're permitted to remove the component
	// entirely when successive OnUp() calls are performed. This
	// means that in the case of "hello/..", the resulting path may
	// be ".".
	t.Run("Reversible1", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker1 := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnRelative().Return(componentWalker1, nil)
		componentWalker2 := mock.NewMockComponentWalker(ctrl)
		componentWalker1.EXPECT().OnDirectory(path.MustNewComponent("hello")).
			Return(path.GotDirectory{Child: componentWalker2, IsReversible: true}, nil)
		componentWalker3 := mock.NewMockComponentWalker(ctrl)
		componentWalker2.EXPECT().OnUp().Return(componentWalker3, nil)

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("hello/.."), s))
		require.Equal(t, ".", builder.GetUNIXString())
	})

	// The same as before, "../hello/.." may evaluate to ".." in
	// case the "hello" directory is reversible.
	t.Run("Reversible2", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker1 := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnRelative().Return(componentWalker1, nil)
		componentWalker2 := mock.NewMockComponentWalker(ctrl)
		componentWalker1.EXPECT().OnUp().Return(componentWalker2, nil)
		componentWalker3 := mock.NewMockComponentWalker(ctrl)
		componentWalker2.EXPECT().OnDirectory(path.MustNewComponent("hello")).
			Return(path.GotDirectory{Child: componentWalker3, IsReversible: true}, nil)
		componentWalker4 := mock.NewMockComponentWalker(ctrl)
		componentWalker3.EXPECT().OnUp().Return(componentWalker4, nil)

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("../hello/.."), s))
		require.Equal(t, "..", builder.GetUNIXString())
	})

	// In case "/hello/world/.." is evaluated and "world" is
	// reversible, the result may be simplified to "/hello/". We
	// should leave the trailing slash in place, as "/hello" may be
	// a symbolic link.
	t.Run("Reversible3", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker1 := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnAbsolute().Return(componentWalker1, nil)
		componentWalker2 := mock.NewMockComponentWalker(ctrl)
		componentWalker1.EXPECT().OnDirectory(path.MustNewComponent("hello")).
			Return(path.GotDirectory{Child: componentWalker2, IsReversible: false}, nil)
		componentWalker3 := mock.NewMockComponentWalker(ctrl)
		componentWalker2.EXPECT().OnDirectory(path.MustNewComponent("world")).
			Return(path.GotDirectory{Child: componentWalker3, IsReversible: true}, nil)
		componentWalker4 := mock.NewMockComponentWalker(ctrl)
		componentWalker3.EXPECT().OnUp().Return(componentWalker4, nil)

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("/hello/world/.."), s))
		require.Equal(t, "/hello/", builder.GetUNIXString())
	})

	// OnTerminal() does not allow returning information whether the
	// component is reversible. This means that joining and
	// appending ".." can't necessarily be simplified.
	t.Run("OnTerminalIsNonReversible", func(t *testing.T) {
		scopeWalker1 := mock.NewMockScopeWalker(ctrl)
		componentWalker1 := mock.NewMockComponentWalker(ctrl)
		scopeWalker1.EXPECT().OnAbsolute().Return(componentWalker1, nil)
		componentWalker1.EXPECT().OnTerminal(path.MustNewComponent("hello"))

		builder1, s1 := path.EmptyBuilder.Join(scopeWalker1)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("/hello"), s1))
		require.Equal(t, "/hello", builder1.GetUNIXString())

		scopeWalker2 := mock.NewMockScopeWalker(ctrl)
		componentWalker2 := mock.NewMockComponentWalker(ctrl)
		scopeWalker2.EXPECT().OnRelative().Return(componentWalker2, nil)
		componentWalker3 := mock.NewMockComponentWalker(ctrl)
		componentWalker2.EXPECT().OnUp().Return(componentWalker3, nil)

		builder2, s2 := builder1.Join(scopeWalker2)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser(".."), s2))
		require.Equal(t, "/hello/..", builder2.GetUNIXString())
	})

	// When encountering a symlink target that is an absolute path
	// without a drive letter, we should assume the path resolves to
	// a location on the same drive.
	t.Run("DriveLetterWithAbsoluteSymlink", func(t *testing.T) {
		scopeWalker1 := mock.NewMockScopeWalker(ctrl)
		componentWalker1 := mock.NewMockComponentWalker(ctrl)
		scopeWalker1.EXPECT().OnDriveLetter('C').Return(componentWalker1, nil)
		scopeWalker2 := mock.NewMockScopeWalker(ctrl)
		componentWalker1.EXPECT().OnTerminal(path.MustNewComponent("hello")).Return(
			&path.GotSymlink{
				Parent: scopeWalker2,
				Target: path.WindowsFormat.NewParser("\\world"),
			},
			nil,
		)
		componentWalker2 := mock.NewMockComponentWalker(ctrl)
		scopeWalker2.EXPECT().OnAbsolute().Return(componentWalker2, nil)
		componentWalker2.EXPECT().OnTerminal(path.MustNewComponent("world"))

		builder1, s1 := path.EmptyBuilder.Join(scopeWalker1)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("C:\\hello"), s1))
		require.Equal(t, "C:\\world", mustGetWindowsString(builder1))
	})

	t.Run("ResolveTerminalSymlink", func(t *testing.T) {
		// If the final component of a Builder is a symbolic
		// link, resolution should continue at its target.
		p, s := path.EmptyBuilder.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("a/b"), s))

		dirX := mock.NewMockComponentWalker(ctrl)
		dirA := mock.NewMockComponentWalker(ctrl)
		dirX.EXPECT().OnDirectory(path.MustNewComponent("a")).
			Return(path.GotDirectory{Child: dirA}, nil)
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		dirA.EXPECT().OnTerminal(path.MustNewComponent("b")).Return(&path.GotSymlink{
			Parent: scopeWalker,
			Target: path.UNIXFormat.NewParser("c"),
		}, nil)
		dirY := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnRelative().Return(dirY, nil)
		dirY.EXPECT().OnTerminal(path.MustNewComponent("c"))
		require.NoError(t, path.Resolve(p, path.NewRelativeScopeWalker(dirX)))
	})

	t.Run("UNCShareInvoke", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnShare("server", "share").Return(componentWalker, nil)
		componentWalker.EXPECT().OnTerminal(path.MustNewComponent("file.txt"))

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("\\\\server\\share\\file.txt"), s))
		require.Equal(t, "\\\\server\\share\\file.txt", mustGetWindowsString(builder))
	})

	t.Run("ExtendedDrivePath", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnDriveLetter('C').Return(componentWalker, nil)
		componentWalker.EXPECT().OnTerminal(path.MustNewComponent("file.txt"))

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("\\\\?\\C:\\file.txt"), s))
		require.Equal(t, "C:\\file.txt", mustGetWindowsString(builder))
	})

	t.Run("ExtendedUNCPath", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnShare("server", "share").Return(componentWalker, nil)
		componentWalker.EXPECT().OnTerminal(path.MustNewComponent("file.txt"))

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("\\\\?\\UNC\\server\\share\\file.txt"), s))
		require.Equal(t, "\\\\server\\share\\file.txt", mustGetWindowsString(builder))
	})

	t.Run("NTObjectNamespaceDrivePath", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnDriveLetter('Z').Return(componentWalker, nil)
		componentWalker.EXPECT().OnTerminal(path.MustNewComponent("file0"))

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("\\??\\Z:\\file0"), s))
		require.Equal(t, "Z:\\file0", mustGetWindowsString(builder))
	})

	t.Run("NTObjectNamespaceUNCPath", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnShare("myserver", "myshare").Return(componentWalker, nil)
		componentWalker.EXPECT().OnTerminal(path.MustNewComponent("data.txt"))

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("\\??\\UNC\\myserver\\myshare\\data.txt"), s))
		require.Equal(t, "\\\\myserver\\myshare\\data.txt", mustGetWindowsString(builder))
	})

	t.Run("DeviceNamespaceDrivePath", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnDriveLetter('C').Return(componentWalker, nil)
		componentWalker.EXPECT().OnTerminal(path.MustNewComponent("file.txt"))

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(`\\.\C:\file.txt`), s))
		require.Equal(t, "C:\\file.txt", mustGetWindowsString(builder))
	})

	t.Run("DeviceNamespaceUNCPath", func(t *testing.T) {
		scopeWalker := mock.NewMockScopeWalker(ctrl)
		componentWalker := mock.NewMockComponentWalker(ctrl)
		scopeWalker.EXPECT().OnShare("server", "share").Return(componentWalker, nil)
		componentWalker.EXPECT().OnTerminal(path.MustNewComponent("file.txt"))

		builder, s := path.EmptyBuilder.Join(scopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(`\\.\UNC\server\share\file.txt`), s))
		require.Equal(t, "\\\\server\\share\\file.txt", mustGetWindowsString(builder))
	})

	t.Run("RelativeDrivePaths", func(t *testing.T) {
		builder1, s := path.EmptyBuilder.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("C:\\a\\b"), s))
		require.Equal(t, "C:\\a\\b", mustGetWindowsString(builder1))

		builder2, s := builder1.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("\\c\\d"), s))
		require.Equal(t, "C:\\c\\d", mustGetWindowsString(builder2))
	})

	t.Run("RelativeUNCPaths", func(t *testing.T) {
		// Unlike drive, an absolute path, such as \Windows, does not appear
		// to be interpretted relative to the current server/share.
		builder1, s := path.EmptyBuilder.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(`\\server\share\folder`), s))
		require.Equal(t, `\\server\share\folder`, mustGetWindowsString(builder1))

		builder2, s := builder1.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.WindowsFormat.NewParser("\\newfolder"), s))
		require.Equal(t, `\newfolder`, mustGetWindowsString(builder2))
	})

	// Tests specifically for WindowsPathFormatDevicePath format.
	t.Run("DevicePathFormat", func(t *testing.T) {
		t.Run("DriveLetterPaths", func(t *testing.T) {
			for from, expectedDevice := range map[string]string{
				"C:\\":               "\\??\\C:\\",
				"C:\\hello":          "\\??\\C:\\hello",
				"C:\\hello\\":        "\\??\\C:\\hello\\",
				"C:\\hello\\world":   "\\??\\C:\\hello\\world",
				"C:\\hello\\world\\": "\\??\\C:\\hello\\world\\",
			} {
				t.Run(from, func(t *testing.T) {
					builder, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
					require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(from), scopeWalker))
					require.Equal(t, expectedDevice, mustGetWindowsDevicePathString(builder))
				})
			}
		})

		t.Run("UNCPaths", func(t *testing.T) {
			for from, expectedDevice := range map[string]string{
				"\\\\server\\share\\":             "\\??\\UNC\\server\\share\\",
				"\\\\server\\share\\hello":        "\\??\\UNC\\server\\share\\hello",
				"\\\\server\\share\\hello\\":      "\\??\\UNC\\server\\share\\hello\\",
				"\\\\server\\share\\hello\\world": "\\??\\UNC\\server\\share\\hello\\world",
			} {
				t.Run(from, func(t *testing.T) {
					builder, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
					require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(from), scopeWalker))
					require.Equal(t, expectedDevice, mustGetWindowsDevicePathString(builder))
				})
			}
		})

		t.Run("RelativePaths", func(t *testing.T) {
			for from, expectedDevice := range map[string]string{
				".":            ".",
				"..":           "..",
				"hello":        "hello",
				"hello\\":      "hello\\",
				"hello\\world": "hello\\world",
			} {
				t.Run(from, func(t *testing.T) {
					builder, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
					require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(from), scopeWalker))

					require.Equal(t, expectedDevice, mustGetWindowsDevicePathString(builder))
				})
			}
		})

		t.Run("AbsolutePaths", func(t *testing.T) {
			// Absolute paths cannot be represented as NT device
			// paths.
			for from, to := range map[string]string{
				"\\":             "\\",
				"\\hello\\world": "\\hello\\world",
			} {
				t.Run(from, func(t *testing.T) {
					builder, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
					require.NoError(t, path.Resolve(path.WindowsFormat.NewParser(from), scopeWalker))
					require.Equal(t, to, mustGetWindowsDevicePathString(builder))
				})
			}
		})
	})
}

func TestBuilderRelativeToReversible(t *testing.T) {
	newBuilder := func(p path.Parser) *path.Builder {
		b, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
		if err := path.Resolve(p, scopeWalker); err != nil {
			panic(err)
		}
		return b
	}

	t.Run("UNIX", func(t *testing.T) {
		for _, testCase := range []struct {
			path     string
			base     string
			expected string
		}{
			{".", ".", "."},
			{"a/b/c", "a", "b/c"},
			{"a/b/c/", "a", "b/c/"},
			{"a/b", "a/b", "."},
			{"a/b/", "a/b", "."},
			{"a", "a/b/c", "../.."},
			{"x/y", "a/b", "../../x/y"},
			{"x/y/", "a/b", "../../x/y/"},
			{"../x", "a", "../../x"},
			{"a/../x", "a", "../x"},
			{"a/../x", "b", "../a/../x"},
			{"a/..", "a/b", "../.."},
			{"/usr/lib", "usr/bin", "../lib"},
			{"/usr/lib/", "usr/bin", "../lib/"},
			{"/", "a/b", "../.."},
			{"/", ".", "."},
		} {
			b := newBuilder(path.UNIXFormat.NewParser(testCase.path))
			require.Equal(
				t,
				testCase.expected,
				b.RelativeToReversible(mustParseForwardPath(testCase.base).ToComponentPath()).GetUNIXString(),
				testCase,
			)
		}
	})

	t.Run("Windows", func(t *testing.T) {
		for _, testCase := range []struct {
			path     string
			base     string
			expected string
		}{
			{"C:\\a\\b\\x", "a/c", "..\\b\\x"},
			{"\\\\server\\share\\a\\x", "a", "x"},
		} {
			b := newBuilder(path.WindowsFormat.NewParser(testCase.path))
			require.Equal(
				t,
				testCase.expected,
				mustGetWindowsString(b.RelativeToReversible(mustParseForwardPath(testCase.base).ToComponentPath())),
				testCase,
			)
		}
	})

	t.Run("Reversibility", func(t *testing.T) {
		// Components that were reversible in the original path
		// should remain reversible. The ".." components that
		// were added should not be.
		b1, scopeWalker := path.EmptyBuilder.Join(path.NewRelativeScopeWalker(path.ReversibleVoidComponentWalker))
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("a/b/c/"), scopeWalker))
		b2, scopeWalker := b1.RelativeToReversible(newTestComponentPath("a", "x")).Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser("../../.."), scopeWalker))
		require.Equal(t, "../..", b2.GetUNIXString())
	})

	t.Run("Chroot", func(t *testing.T) {
		// Builder.RelativeToReversible() can be used to compute
		// the target of a symbolic link located in directory d,
		// where the target is resolved as if d's root directory
		// were the root directory of the file system. This
		// means that ".." components that are applied against
		// the root directory are discarded.
		for _, testCase := range []struct {
			d        string
			target   string
			expected string
		}{
			{"usr/bin", "/etc/alternatives/java", "../../etc/alternatives/java"},
			{"usr/bin", "../lib/libfoo.so", "../lib/libfoo.so"},
			{"bin", "../../foo", "../foo"},
			{".", "../..", "."},
			{"a/b", "/", "../.."},
			{"d", "a/../../b", "a/../../b"},
			{"usr/bin", "/etc/foo/", "../../etc/foo/"},
			{"etc/foo", "/etc/x", "../x"},
			{"a", "/a/b/../c", "b/../c"},
		} {
			// Resolve d with a trailing slash. Otherwise its
			// final component is resolved through
			// OnTerminal(), causing Builder to consider it
			// non-reversible.
			d := mustParseForwardPath(testCase.d)
			dWithTrailingSlash, _ := d.Join(path.VoidComponentWalker)
			b1, scopeWalker := path.RootBuilder.Join(path.NewRelativeScopeWalker(path.ReversibleVoidComponentWalker))
			require.NoError(t, path.Resolve(*dWithTrailingSlash, scopeWalker))
			b2, scopeWalker := b1.Join(path.VoidScopeWalker)
			require.NoError(t, path.Resolve(path.UNIXFormat.NewParser(testCase.target), scopeWalker))
			require.Equal(t, testCase.expected, b2.RelativeToReversible(d.ToComponentPath()).GetUNIXString(), testCase)
		}
	})
}

func TestBuilderStripTrailingSlash(t *testing.T) {
	for _, testCase := range []struct {
		path     string
		original string
		stripped string
	}{
		{".", ".", "."},
		{"/", "/", "/"},
		{"a", "a", "a"},
		{"a/", "a/", "a"},
		{"/a/b/", "/a/b/", "/a/b"},
		{"../", "..", ".."},
		{"a/../", "a/..", "a/.."},
	} {
		b, scopeWalker := path.EmptyBuilder.Join(path.VoidScopeWalker)
		require.NoError(t, path.Resolve(path.UNIXFormat.NewParser(testCase.path), scopeWalker))
		require.Equal(t, testCase.stripped, b.StripTrailingSlash().GetUNIXString(), testCase.path)

		// The original path should be left intact.
		require.Equal(t, testCase.original, b.GetUNIXString(), testCase.path)
	}
}
