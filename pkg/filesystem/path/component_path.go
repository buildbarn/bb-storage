package path

import (
	"strings"

	"github.com/buildbarn/bb-storage/pkg/util"
)

// ComponentPath is a normalized relative path that only traverses
// downward, in the form of a list of filenames. Both nil and the empty
// list correspond to path ".".
//
// As opposed to ForwardPath, ComponentPath is not capable of storing a
// trailing slash. It should therefore be used to describe locations at
// which a trailing slash has no meaning, such as the location of a
// regular file, or that of an object that is already known to be a
// directory. ForwardPath should be used for paths that still need to be
// resolved, where a trailing slash affects the outcome.
//
// As opposed to Trace, ComponentPath provides random access to its
// components, making it suitable for comparing and slicing paths. Trace
// is better suited for constructing paths incrementally, as appending
// to it does not require copying.
//
// As this type is a plain slice, the usual rules around sharing of
// storage apply when modifying or appending to it.
//
// This type should not be confused with ComponentsList, which holds the
// names of files that all reside in the same directory.
type ComponentPath []Component

var (
	_ Parser   = ComponentPath{}
	_ Stringer = ComponentPath{}
)

// ToForwardPath converts the path to a ForwardPath that does not have a
// trailing slash. The resulting path shares its storage with the
// original, meaning that the elements of the original must not be
// modified afterwards.
func (p ComponentPath) ToForwardPath() ForwardPath {
	if len(p) == 0 {
		return ForwardPath{}
	}
	return ForwardPath{
		components: p[:len(p):len(p)],
	}
}

// RelativeToReversible returns the relative path that needs to be
// traversed to get from directory base to the location of the path.
// Both paths are interpreted as being relative to the same directory.
//
// Components of base following the common prefix of both paths are
// replaced by ".." components. This is only correct if these components
// are reversible, meaning that they are directories and not symbolic
// links.
func (p ComponentPath) RelativeToReversible(base ComponentPath) RelativePath {
	matchingCount := 0
	for matchingCount < len(p) && matchingCount < len(base) && p[matchingCount] == base[matchingCount] {
		matchingCount++
	}
	return RelativePath{
		up:   len(base) - matchingCount,
		down: p[matchingCount:].ToForwardPath(),
	}
}

func (p ComponentPath) writeToStringBuilder(separator byte, sb *strings.Builder) {
	for i, component := range p {
		if i > 0 {
			sb.WriteByte(separator)
		}
		sb.WriteString(component.String())
	}
}

func (p ComponentPath) validateWindowsComponents() error {
	for _, component := range p {
		componentStr := component.String()
		if err := validateWindowsComponent(componentStr); err != nil {
			return util.StatusWrapf(err, "Invalid pathname component %#v", componentStr)
		}
	}
	return nil
}

// GetUNIXString returns a string representation of the path for use on
// UNIX-like operating systems.
func (p ComponentPath) GetUNIXString() string {
	return p.ToForwardPath().GetUNIXString()
}

// GetWindowsString returns a string representation of the path for use
// on Windows.
func (p ComponentPath) GetWindowsString(format WindowsPathFormat) (string, error) {
	return p.ToForwardPath().GetWindowsString(format)
}

// ParseScope is provided, so that ComponentPath implements the Parser
// interface. This makes it possible to resolve a ComponentPath, or use
// it as the target of a symbolic link.
func (p ComponentPath) ParseScope(scopeWalker ScopeWalker) (next ComponentWalker, remainder RelativeParser, err error) {
	return p.ToForwardPath().ParseScope(scopeWalker)
}
