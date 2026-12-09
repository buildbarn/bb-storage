package path

import (
	"strings"

	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ForwardPath is a normalized relative path that only traverses
// downward: it consists of zero or more filenames, and contains no "."
// or ".." components. It may have a trailing slash, requiring that it
// resolves to a directory. The zero value corresponds to path ".".
//
// Unlike Trace, ForwardPath provides random access to its components,
// making it suitable for comparing and slicing paths. Trace is better
// suited for constructing paths incrementally, as appending to it does
// not modify paths that share the same prefix.
type ForwardPath struct {
	// Set to nil if the path is empty, so that instances can be
	// compared using reflect.DeepEqual().
	components []Component

	// Only set if components is non-empty, as paths that don't
	// contain any filenames always refer to a directory.
	trailingSlash bool
}

var (
	_ Parser   = ForwardPath{}
	_ Stringer = ForwardPath{}
)

// NewForwardPath creates a ForwardPath that consists of the provided
// pathname components, without a trailing slash.
func NewForwardPath(components ...Component) ForwardPath {
	if len(components) == 0 {
		return ForwardPath{}
	}
	return ForwardPath{
		components: append([]Component(nil), components...),
	}
}

// ToList returns the pathname components of the path. The resulting
// list must not be modified. Appending to it is permitted, as this
// does not affect the path.
func (p ForwardPath) ToList() []Component {
	return p.components[:len(p.components):len(p.components)]
}

// Append a pathname component to the path. The resulting path does not
// have a trailing slash. The original path is left intact.
func (p ForwardPath) Append(component Component) ForwardPath {
	return ForwardPath{
		components: append(p.ToList(), component),
	}
}

// StripTrailingSlash returns a copy of the path that does not have a
// trailing slash.
func (p ForwardPath) StripTrailingSlash() ForwardPath {
	p.trailingSlash = false
	return p
}

// RelativeToReversible returns the relative path that needs to be
// traversed to get from directory base to the location of the path.
// Both paths are interpreted as being relative to the same directory.
// The trailing slash of the path is preserved.
//
// Components of base following the common prefix of both paths are
// replaced by ".." components. This is only correct if these components
// are reversible, meaning that they are directories and not symbolic
// links.
func (p ForwardPath) RelativeToReversible(base ForwardPath) RelativePath {
	matchingCount := 0
	for matchingCount < len(p.components) && matchingCount < len(base.components) && p.components[matchingCount] == base.components[matchingCount] {
		matchingCount++
	}
	var down ForwardPath
	if matchingCount < len(p.components) {
		down = ForwardPath{
			// Clip the capacity, so that appending to the
			// resulting path does not modify the original.
			components:    p.components[matchingCount:len(p.components):len(p.components)],
			trailingSlash: p.trailingSlash,
		}
	}
	return RelativePath{
		up:   len(base.components) - matchingCount,
		down: down,
	}
}

func (p ForwardPath) writeToStringBuilder(separator byte, sb *strings.Builder) {
	for i, component := range p.components {
		if i > 0 {
			sb.WriteByte(separator)
		}
		sb.WriteString(component.String())
	}
	if p.trailingSlash {
		sb.WriteByte(separator)
	}
}

// GetUNIXString returns a string representation of the path for use on
// UNIX-like operating systems.
func (p ForwardPath) GetUNIXString() string {
	if len(p.components) == 0 {
		return "."
	}
	var sb strings.Builder
	p.writeToStringBuilder('/', &sb)
	return sb.String()
}

// GetWindowsString returns a string representation of the path for use
// on Windows.
func (p ForwardPath) GetWindowsString(format WindowsPathFormat) (string, error) {
	if len(p.components) == 0 {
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
	for _, component := range p.components {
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

// Join returns a ComponentWalker that forwards all calls to another
// ComponentWalker, while recording the location to which resolution
// leads as a ForwardPath. Resolution starts at the location described
// by the current path, which is left intact. The components of the
// current path are assumed to be directories that are not symbolic
// links, meaning that ".." components may remove them. As the current
// path refers to a directory, the resulting path has a trailing slash
// if resolution does not lead to any further components. Calling Join()
// without performing any resolution can thus be used to add a trailing
// slash to a path.
//
// Symbolic links returned by the underlying ComponentWalker are
// followed, meaning that the resulting path does not contain them.
// ".." components cause the last pathname component to be removed, but
// only if the underlying ComponentWalker reported the corresponding
// directory as being reversible. As ForwardPath cannot represent ".."
// components, resolution fails if this is not the case, or if no
// pathname components are left to be removed.
//
// The resulting path has a trailing slash if resolution ended in a
// directory that was entered, as opposed to a final component that
// was looked up. This means that resolving "a/b/" yields a path with a
// trailing slash, while resolving "a/b" does not. Like Builder, a
// trailing slash is also added if the path ends with "..".
//
// The returned ComponentWalker is unaware of the scope in which
// resolution takes place. Callers are expected to wrap it using
// NewRelativeScopeWalker() or NewAbsoluteScopeWalker(). The targets of
// symbolic links may be absolute, in which case the recorded path is
// cleared. Callers that permit absolute symbolic link targets must
// therefore ensure that the current path describes the location of the
// provided ComponentWalker relative to the root directory.
//
// To convert the string representation of a path to a ForwardPath,
// VoidComponentWalker may be provided:
//
//	p, componentWalker := path.ForwardPath{}.Join(path.VoidComponentWalker)
//	err := path.Resolve(
//		path.UNIXFormat.NewParser("a/b/c"),
//		path.NewRelativeScopeWalker(componentWalker),
//	)
func (p ForwardPath) Join(componentWalker ComponentWalker) (*ForwardPath, ComponentWalker) {
	r := &forwardPathRecorder{}
	if len(p.components) > 0 {
		r.path = ForwardPath{
			components:    append([]Component(nil), p.components...),
			trailingSlash: true,
		}
	}
	return &r.path, r.getComponentWalker(componentWalker)
}

// forwardPathRecorder holds the state of a ForwardPath that is being
// constructed by ForwardPath.Join().
type forwardPathRecorder struct {
	path ForwardPath

	// Pathname components at this index and beyond may be removed
	// when ".." components are encountered.
	firstReversibleIndex int
}

func (r *forwardPathRecorder) getComponentWalker(base ComponentWalker) ComponentWalker {
	return &forwardPathRecordingComponentWalker{
		base:     base,
		recorder: r,
	}
}

func (r *forwardPathRecorder) getScopeWalker(base ScopeWalker) ScopeWalker {
	return &forwardPathRecordingScopeWalker{
		base:     base,
		recorder: r,
	}
}

type forwardPathRecordingScopeWalker struct {
	base     ScopeWalker
	recorder *forwardPathRecorder
}

func (w *forwardPathRecordingScopeWalker) OnAbsolute() (ComponentWalker, error) {
	componentWalker, err := w.base.OnAbsolute()
	if err != nil {
		return nil, err
	}
	w.recorder.path = ForwardPath{}
	w.recorder.firstReversibleIndex = 0
	return w.recorder.getComponentWalker(componentWalker), nil
}

func (w *forwardPathRecordingScopeWalker) OnRelative() (ComponentWalker, error) {
	componentWalker, err := w.base.OnRelative()
	if err != nil {
		return nil, err
	}
	return w.recorder.getComponentWalker(componentWalker), nil
}

func (forwardPathRecordingScopeWalker) OnDriveLetter(drive rune) (ComponentWalker, error) {
	return nil, status.Error(codes.InvalidArgument, "Path has a drive letter, which cannot be represented as a forward path")
}

func (forwardPathRecordingScopeWalker) OnShare(server, share string) (ComponentWalker, error) {
	return nil, status.Error(codes.InvalidArgument, "Path has a UNC prefix, which cannot be represented as a forward path")
}

type forwardPathRecordingComponentWalker struct {
	base     ComponentWalker
	recorder *forwardPathRecorder
}

func (cw *forwardPathRecordingComponentWalker) OnDirectory(name Component) (GotDirectoryOrSymlink, error) {
	r, err := cw.base.OnDirectory(name)
	if err != nil {
		return nil, err
	}
	switch rv := r.(type) {
	case GotDirectory:
		p := &cw.recorder.path
		p.components = append(p.components, name)
		p.trailingSlash = true
		if !rv.IsReversible {
			cw.recorder.firstReversibleIndex = len(p.components)
		}
		rv.Child = cw.recorder.getComponentWalker(rv.Child)
		return rv, nil
	case GotSymlink:
		rv.Parent = cw.recorder.getScopeWalker(rv.Parent)
		return rv, nil
	default:
		panic("Missing result")
	}
}

func (cw *forwardPathRecordingComponentWalker) OnTerminal(name Component) (*GotSymlink, error) {
	r, err := cw.base.OnTerminal(name)
	if err != nil {
		return nil, err
	}
	if r == nil {
		p := &cw.recorder.path
		p.components = append(p.components, name)
		p.trailingSlash = false
		cw.recorder.firstReversibleIndex = len(p.components)
		return nil, nil
	}
	r.Parent = cw.recorder.getScopeWalker(r.Parent)
	return r, nil
}

func (cw *forwardPathRecordingComponentWalker) OnUp() (ComponentWalker, error) {
	r := cw.recorder
	p := &r.path
	if len(p.components) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Path resolves to a location above the root of the forward path")
	}
	if r.firstReversibleIndex >= len(p.components) {
		return nil, status.Errorf(codes.InvalidArgument, "Path contains a \"..\" component following %#v, which may be a symbolic link", p.components[len(p.components)-1].String())
	}
	componentWalker, err := cw.base.OnUp()
	if err != nil {
		return nil, err
	}
	if len(p.components) == 1 {
		*p = ForwardPath{}
	} else {
		p.components = p.components[:len(p.components)-1]
		p.trailingSlash = true
	}
	return r.getComponentWalker(componentWalker), nil
}
