package path

import (
	"strings"
)

// RelativePath is a normalized relative path. It consists of zero or
// more ".." components, followed by a ForwardPath. As ForwardPath keeps
// track of trailing slashes, so does RelativePath.
//
// RelativePath can be used to construct the target of a symbolic link
// that refers to another location within the same directory hierarchy,
// without needing to perform any string manipulation. The zero value
// corresponds to path ".".
type RelativePath struct {
	up   int
	down ForwardPath
}

var (
	_ Parser   = RelativePath{}
	_ Stringer = RelativePath{}
)

// NewRelativePath creates a RelativePath that first traverses up a
// given number of directories, followed by traversing down into the
// directories or file contained in a ForwardPath.
func NewRelativePath(up int, down ForwardPath) RelativePath {
	if up < 0 {
		panic("negative number of \"..\" components")
	}
	return RelativePath{
		up:   up,
		down: down,
	}
}

// GetUp returns the number of leading ".." components of the path.
func (p RelativePath) GetUp() int {
	return p.up
}

// GetDown returns the filenames that follow the leading ".."
// components of the path.
func (p RelativePath) GetDown() ForwardPath {
	return p.down
}

// StripTrailingSlash returns a copy of the path that does not have a
// trailing slash.
func (p RelativePath) StripTrailingSlash() RelativePath {
	p.down = p.down.StripTrailingSlash()
	return p
}

func (p RelativePath) writeToStringBuilder(separator byte, sb *strings.Builder) {
	for i := 0; i < p.up; i++ {
		if i > 0 {
			sb.WriteByte(separator)
		}
		sb.WriteString("..")
	}
	if len(p.down.components) > 0 {
		if p.up > 0 {
			sb.WriteByte(separator)
		}
		p.down.writeToStringBuilder(separator, sb)
	}
}

// GetUNIXString returns a string representation of the path for use on
// UNIX-like operating systems.
func (p RelativePath) GetUNIXString() string {
	if p.up == 0 && len(p.down.components) == 0 {
		return "."
	}
	var sb strings.Builder
	p.writeToStringBuilder('/', &sb)
	return sb.String()
}

// GetWindowsString returns a string representation of the path for use
// on Windows.
func (p RelativePath) GetWindowsString(format WindowsPathFormat) (string, error) {
	if p.up == 0 && len(p.down.components) == 0 {
		return ".", nil
	}
	if err := p.down.components.validateWindowsComponents(); err != nil {
		return "", err
	}
	var sb strings.Builder
	p.writeToStringBuilder('\\', &sb)
	return sb.String(), nil
}

// ParseScope is provided, so that RelativePath implements the Parser
// interface. This makes it possible to resolve a RelativePath, or use
// it as the target of a symbolic link.
func (p RelativePath) ParseScope(scopeWalker ScopeWalker) (next ComponentWalker, remainder RelativeParser, err error) {
	next, err = scopeWalker.OnRelative()
	if err != nil {
		return nil, nil, err
	}
	return next, relativePathRelativeParser{
		up:            p.up,
		down:          p.down.components,
		trailingSlash: p.down.trailingSlash,
	}, nil
}

// relativePathRelativeParser is an implementation of RelativeParser
// that is backed by the contents of a RelativePath.
type relativePathRelativeParser struct {
	up            int
	down          []Component
	trailingSlash bool
}

func (rp relativePathRelativeParser) ParseFirstComponent(componentWalker ComponentWalker, mustBeDirectory bool) (next GotDirectoryOrSymlink, remainder RelativeParser, err error) {
	if rp.up > 0 {
		parent, err := componentWalker.OnUp()
		if err != nil {
			return nil, nil, err
		}
		return GotDirectory{Child: parent}, relativePathRelativeParser{
			up:            rp.up - 1,
			down:          rp.down,
			trailingSlash: rp.trailingSlash,
		}, nil
	}

	// Stop parsing if there are no components left.
	if len(rp.down) == 0 {
		return GotDirectory{Child: componentWalker}, nil, nil
	}
	name := rp.down[0]
	if len(rp.down) > 1 || rp.trailingSlash || mustBeDirectory {
		r, err := componentWalker.OnDirectory(name)
		return r, relativePathRelativeParser{
			down:          rp.down[1:],
			trailingSlash: rp.trailingSlash,
		}, err
	}

	r, err := componentWalker.OnTerminal(name)
	if err != nil || r == nil {
		return nil, nil, err
	}
	return *r, nil, nil
}
