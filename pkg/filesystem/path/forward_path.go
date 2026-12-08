package path

import (
	"strings"

	"github.com/buildbarn/bb-storage/pkg/util"
)

// ForwardPath is a normalized relative path that only traverses
// downward: it consists of zero or more filenames, and contains no "."
// or ".." components. An empty ForwardPath corresponds to path ".".
// Functions in this package return nil for empty paths, so that they
// can be compared using reflect.DeepEqual().
//
// Unlike Trace, ForwardPath provides random access to its components,
// making it suitable for comparing and slicing paths. Trace is better
// suited for constructing paths incrementally, as appending to it does
// not modify paths that share the same prefix.
type ForwardPath []Component

var (
	_ Parser   = ForwardPath{}
	_ Stringer = ForwardPath{}
)

// RelativeToReversible returns the relative path that needs to be
// traversed to get from directory base to the location of the path.
// Both paths are interpreted as being relative to the same directory.
//
// Components of base following the common prefix of both paths are
// replaced by ".." components. This is only correct if these components
// are reversible, meaning that they are directories and not symbolic
// links.
func (p ForwardPath) RelativeToReversible(base ForwardPath) RelativePath {
	matchingCount := 0
	for matchingCount < len(p) && matchingCount < len(base) && p[matchingCount] == base[matchingCount] {
		matchingCount++
	}
	var down ForwardPath
	if matchingCount < len(p) {
		// Clip the capacity, so that appending to the
		// resulting path does not modify the original.
		down = p[matchingCount:len(p):len(p)]
	}
	return RelativePath{
		up:   len(base) - matchingCount,
		down: down,
	}
}

func (p ForwardPath) writeToStringBuilder(separator byte, sb *strings.Builder) {
	for i, component := range p {
		if i > 0 {
			sb.WriteByte(separator)
		}
		sb.WriteString(component.String())
	}
}

// GetUNIXString returns a string representation of the path for use on
// UNIX-like operating systems.
func (p ForwardPath) GetUNIXString() string {
	if len(p) == 0 {
		return "."
	}
	var sb strings.Builder
	p.writeToStringBuilder('/', &sb)
	return sb.String()
}

// GetWindowsString returns a string representation of the path for use
// on Windows.
func (p ForwardPath) GetWindowsString(format WindowsPathFormat) (string, error) {
	if len(p) == 0 {
		return ".", nil
	}

	// Ensure that we only emit paths with filenames that are valid
	// on Windows.
	if err := p.validateWindowsComponents(); err != nil {
		return "", err
	}

	var sb strings.Builder
	p.writeToStringBuilder('\\', &sb)
	return sb.String(), nil
}

func (p ForwardPath) validateWindowsComponents() error {
	for _, component := range p {
		componentStr := component.String()
		if err := validateWindowsComponent(componentStr); err != nil {
			return util.StatusWrapf(err, "Invalid pathname component %#v", componentStr)
		}
	}
	return nil
}

// ParseScope is provided, so that ForwardPath implements the Parser
// interface. This makes it possible to resolve a ForwardPath, or use
// it as the target of a symbolic link.
func (p ForwardPath) ParseScope(scopeWalker ScopeWalker) (next ComponentWalker, remainder RelativeParser, err error) {
	return RelativePath{down: p}.ParseScope(scopeWalker)
}
